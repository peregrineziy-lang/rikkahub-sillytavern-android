package me.rerere.rikkahub.data.sync

import android.content.Context
import android.net.Uri
import androidx.core.net.toUri
import kotlinx.serialization.Serializable
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.withContext
import kotlinx.serialization.decodeFromString
import kotlinx.serialization.encodeToString
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonElement
import kotlinx.serialization.json.JsonNull
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.contentOrNull
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import kotlinx.serialization.json.decodeFromJsonElement
import me.rerere.rikkahub.data.db.entity.UsageRecordEntity
import me.rerere.rikkahub.data.files.FileFolders
import me.rerere.rikkahub.data.files.FilesManager
import me.rerere.rikkahub.data.model.Conversation
import me.rerere.rikkahub.data.repository.ConversationRepository
import me.rerere.rikkahub.utils.JsonInstant
import java.io.ByteArrayOutputStream
import java.io.File
import java.io.FileOutputStream
import java.io.InputStream
import java.io.OutputStream
import java.security.MessageDigest
import java.time.Instant
import java.util.UUID
import java.util.zip.ZipEntry
import java.util.zip.ZipFile
import java.util.zip.ZipOutputStream

/**
 * Versioned, single-conversation archive. Imports always create a new conversation;
 * the existing conversation and its files are never overwritten.
 */
class ConversationArchiveManager(
    private val context: Context,
    private val conversationRepository: ConversationRepository,
    private val filesManager: FilesManager,
) {
    companion object {
        private const val FORMAT = "huadeng-conversation"
        private const val VERSION = 1
        private const val MANIFEST_ENTRY = "manifest.json"
        private const val CONVERSATION_ENTRY = "conversation.json"
        private const val USAGE_ENTRY = "usage.json"
        private const val MAX_ARCHIVE_BYTES = 512L * 1024 * 1024
        private const val MAX_CONVERSATION_BYTES = 128L * 1024 * 1024
        private const val MAX_USAGE_BYTES = 16L * 1024 * 1024
        private const val MAX_MANIFEST_BYTES = 1024L * 1024
        private const val MAX_ATTACHMENT_BYTES = 128L * 1024 * 1024
        private const val MAX_TOTAL_ATTACHMENT_BYTES = 384L * 1024 * 1024
        private const val MAX_ATTACHMENTS = 256
        private const val MAX_ZIP_ENTRIES = MAX_ATTACHMENTS + 3
    }

    @Serializable
    private data class ArchiveManifest(
        val format: String,
        val version: Int,
        val exportedAt: String,
        val conversationSha256: String,
        val usageSha256: String,
        val attachments: List<ArchiveAttachment>,
    )

    @Serializable
    private data class ArchiveAttachment(
        val originalUri: String,
        val entry: String,
        val displayName: String,
        val mimeType: String,
        val size: Long,
        val sha256: String,
    )

    @Serializable
    private data class UsageSnapshot(
        val createdAt: Long,
        val source: String,
        val providerId: String? = null,
        val modelId: String? = null,
        val modelName: String? = null,
        val assistantId: String? = null,
        val promptTokens: Int,
        val completionTokens: Int,
        val cachedTokens: Int,
    )

    private data class StagedAttachment(
        val descriptor: ArchiveAttachment,
        val file: File,
    )

    suspend fun export(conversation: Conversation): File = withContext(Dispatchers.IO) {
        val stage = File(context.cacheDir, "conversation-export-${UUID.randomUUID()}")
        check(stage.mkdirs()) { "Cannot create conversation export staging directory" }
        val archive = File.createTempFile("conversation-", ".zip", context.cacheDir)
        try {
            require(conversation.messageNodes.none { node ->
                node.messages.any { message -> message.hasBase64Part() }
            }) {
                "Conversation still contains embedded base64 media; wait for local attachment conversion before exporting"
            }
            val conversationJson = JsonInstant.encodeToString(conversation)
            val usageJson = JsonInstant.encodeToString(
                conversationRepository.getUsageRecordsOfConversation(conversation.id).map {
                    UsageSnapshot(
                        createdAt = it.createdAt,
                        source = it.source,
                        providerId = it.providerId,
                        modelId = it.modelId,
                        modelName = it.modelName,
                        assistantId = it.assistantId,
                        promptTokens = it.promptTokens,
                        completionTokens = it.completionTokens,
                        cachedTokens = it.cachedTokens,
                    )
                }
            )
            val conversationBytes = conversationJson.toByteArray(Charsets.UTF_8)
            val usageBytes = usageJson.toByteArray(Charsets.UTF_8)
            require(conversationBytes.size.toLong() <= MAX_CONVERSATION_BYTES) {
                "Conversation is too large to export"
            }
            require(usageBytes.size.toLong() <= MAX_USAGE_BYTES) {
                "Conversation usage history is too large to export"
            }

            val staged = mutableListOf<StagedAttachment>()
            val seenUris = mutableSetOf<String>()
            var totalAttachmentBytes = 0L
            conversation.files.forEachIndexed { index, uri ->
                val originalUri = uri.toString()
                if (!seenUris.add(originalUri)) return@forEachIndexed
                require(staged.size < MAX_ATTACHMENTS) { "Too many conversation attachments" }
                val file = File(stage, "attachment-$index")
                val input = context.contentResolver.openInputStream(uri)
                    ?: error("Cannot read conversation attachment: $originalUri")
                val (size, sha256) = input.use { source ->
                    FileOutputStream(file).use { target ->
                        copyAndDigest(source, target, MAX_ATTACHMENT_BYTES)
                    }
                }
                totalAttachmentBytes += size
                require(totalAttachmentBytes <= MAX_TOTAL_ATTACHMENT_BYTES) {
                    "Conversation attachments exceed the archive size limit"
                }
                val displayName = safeFileName(uri.lastPathSegment ?: "attachment-$index")
                val entry = "attachments/${index.toString().padStart(4, '0')}-$displayName"
                staged += StagedAttachment(
                    ArchiveAttachment(
                        originalUri = originalUri,
                        entry = entry,
                        displayName = displayName,
                        mimeType = context.contentResolver.getType(uri) ?: "application/octet-stream",
                        size = size,
                        sha256 = sha256,
                    ),
                    file,
                )
            }

            val manifest = ArchiveManifest(
                format = FORMAT,
                version = VERSION,
                exportedAt = Instant.now().toString(),
                conversationSha256 = sha256(conversationBytes),
                usageSha256 = sha256(usageBytes),
                attachments = staged.map { it.descriptor },
            )
            val manifestBytes = JsonInstant.encodeToString(manifest).toByteArray(Charsets.UTF_8)
            require(manifestBytes.size.toLong() <= MAX_MANIFEST_BYTES) { "Archive manifest is too large" }

            ZipOutputStream(archive.outputStream().buffered()).use { zip ->
                zip.putNextEntry(ZipEntry(MANIFEST_ENTRY))
                zip.write(manifestBytes)
                zip.closeEntry()

                zip.putNextEntry(ZipEntry(CONVERSATION_ENTRY))
                zip.write(conversationBytes)
                zip.closeEntry()

                zip.putNextEntry(ZipEntry(USAGE_ENTRY))
                zip.write(usageBytes)
                zip.closeEntry()

                staged.forEach { item ->
                    zip.putNextEntry(ZipEntry(item.descriptor.entry))
                    item.file.inputStream().buffered().use { it.copyTo(zip) }
                    zip.closeEntry()
                }
            }
            require(archive.length() <= MAX_ARCHIVE_BYTES) { "Conversation archive exceeds the size limit" }
            return@withContext archive
        } catch (error: Throwable) {
            archive.delete()
            throw error
        } finally {
            stage.deleteRecursively()
        }
    }

    suspend fun importFromUri(uri: Uri): Conversation = withContext(Dispatchers.IO) {
        val stage = File(context.cacheDir, "conversation-import-${UUID.randomUUID()}")
        check(stage.mkdirs()) { "Cannot create conversation import staging directory" }
        val createdFiles = mutableListOf<Uri>()
        var inserted = false
        try {
            val archiveFile = File(stage, "incoming.zip")
            val input = context.contentResolver.openInputStream(uri)
                ?: error("Cannot read selected conversation archive")
            input.use { source ->
                FileOutputStream(archiveFile).use { target ->
                    copyLimited(source, target, MAX_ARCHIVE_BYTES)
                }
            }

            ZipFile(archiveFile).use { zip ->
                val entries = linkedMapOf<String, ZipEntry>()
                val enumeration = zip.entries()
                while (enumeration.hasMoreElements()) {
                    val entry = enumeration.nextElement()
                    if (entry.isDirectory) continue
                    require(isSafeEntryName(entry.name)) { "Unsafe archive path: ${entry.name}" }
                    require(entries.put(entry.name, entry) == null) {
                        "Duplicate archive entry: ${entry.name}"
                    }
                    require(entries.size <= MAX_ZIP_ENTRIES) { "Too many archive entries" }
                }

                val manifestBytes = readEntry(zip, entries[MANIFEST_ENTRY], MAX_MANIFEST_BYTES)
                val manifest = JsonInstant.decodeFromString<ArchiveManifest>(
                    manifestBytes.toString(Charsets.UTF_8)
                )
                require(manifest.format == FORMAT) { "Unsupported conversation archive format" }
                require(manifest.version == VERSION) { "Unsupported conversation archive version: ${manifest.version}" }
                require(manifest.attachments.size <= MAX_ATTACHMENTS) { "Too many conversation attachments" }

                val conversationBytes = readEntry(zip, entries[CONVERSATION_ENTRY], MAX_CONVERSATION_BYTES)
                val usageBytes = readEntry(zip, entries[USAGE_ENTRY], MAX_USAGE_BYTES)
                require(sha256(conversationBytes) == manifest.conversationSha256) {
                    "Conversation data checksum mismatch"
                }
                require(sha256(usageBytes) == manifest.usageSha256) {
                    "Usage history checksum mismatch"
                }

                val uriMap = linkedMapOf<String, String>()
                val declaredEntries = mutableSetOf<String>()
                var totalAttachmentBytes = 0L
                manifest.attachments.forEachIndexed { index, attachment ->
                    require(attachment.originalUri.isNotBlank()) { "Invalid attachment reference" }
                    require(attachment.entry.startsWith("attachments/") && isSafeEntryName(attachment.entry)) {
                        "Unsafe attachment path"
                    }
                    require(declaredEntries.add(attachment.entry)) { "Duplicate attachment path" }
                    val zipEntry = entries[attachment.entry] ?: error("Missing attachment: ${attachment.entry}")
                    val stagedFile = File(stage, "imported-attachment-$index")
                    val inputStream = zip.getInputStream(zipEntry)
                    val (size, digest) = inputStream.use { source ->
                        FileOutputStream(stagedFile).use { target ->
                            copyAndDigest(source, target, MAX_ATTACHMENT_BYTES)
                        }
                    }
                    require(size == attachment.size && digest == attachment.sha256) {
                        "Attachment checksum or size mismatch: ${attachment.displayName}"
                    }
                    totalAttachmentBytes += size
                    require(totalAttachmentBytes <= MAX_TOTAL_ATTACHMENT_BYTES) {
                        "Conversation attachments exceed the archive size limit"
                    }

                    val managed = filesManager.saveManagedFromUri(
                        folder = FileFolders.UPLOAD,
                        uri = stagedFile.toUri(),
                        displayName = safeFileName(attachment.displayName),
                        mimeType = attachment.mimeType.ifBlank { "application/octet-stream" },
                    )
                    val newUri = filesManager.getFile(managed).toUri()
                    createdFiles += newUri
                    require(uriMap.put(attachment.originalUri, newUri.toString()) == null) {
                        "Duplicate original attachment reference"
                    }
                }

                val conversationElement = JsonInstant.parseToJsonElement(
                    conversationBytes.toString(Charsets.UTF_8)
                )
                val withFiles = rewriteUris(conversationElement, uriMap)
                val newConversationElement = remapConversationIds(withFiles)
                val conversation = JsonInstant.decodeFromJsonElement<Conversation>(newConversationElement)
                val newUsage = JsonInstant.decodeFromString<List<UsageSnapshot>>(
                    usageBytes.toString(Charsets.UTF_8)
                ).map { record ->
                    UsageRecordEntity(
                        createdAt = record.createdAt,
                        source = record.source,
                        providerId = record.providerId,
                        modelId = record.modelId,
                        modelName = record.modelName,
                        assistantId = record.assistantId,
                        conversationId = conversation.id.toString(),
                        promptTokens = record.promptTokens,
                        completionTokens = record.completionTokens,
                        cachedTokens = record.cachedTokens,
                    )
                }
                conversationRepository.insertConversationWithUsage(conversation, newUsage)
                inserted = true
                return@withContext conversation
            }
        } catch (error: Throwable) {
            if (!inserted && createdFiles.isNotEmpty()) {
                filesManager.deleteChatFiles(createdFiles)
            }
            throw error
        } finally {
            stage.deleteRecursively()
        }
    }

    private fun rewriteUris(element: JsonElement, mapping: Map<String, String>): JsonElement =
        when (element) {
            is JsonObject -> JsonObject(element.mapValues { (_, value) -> rewriteUris(value, mapping) })
            is JsonArray -> JsonArray(element.map { rewriteUris(it, mapping) })
            JsonNull -> JsonNull
            is JsonPrimitive -> if (element.isString) {
                mapping[element.content]?.let(::JsonPrimitive) ?: element
            } else {
                element
            }
        }

    private fun remapConversationIds(element: JsonElement): JsonObject {
        val root = element as? JsonObject ?: error("Conversation archive payload is not an object")
        val nodes = root["messageNodes"] as? JsonArray ?: error("Conversation archive has no message nodes")
        val newConversationId = UUID.randomUUID().toString()
        val nodeIds = linkedMapOf<String, String>()
        val newNodes = nodes.map { node ->
            val nodeObject = node as? JsonObject ?: error("Invalid message node in archive")
            val oldNodeId = nodeObject["id"]?.jsonPrimitive?.contentOrNull
                ?: error("Message node has no ID")
            val newNodeId = UUID.randomUUID().toString()
            require(nodeIds.put(oldNodeId, newNodeId) == null) { "Duplicate message node ID in archive" }
            JsonObject(nodeObject.toMutableMap().apply {
                this["id"] = JsonPrimitive(newNodeId)
            })
        }
        val speakers = (root["speakerMap"] as? JsonObject).orEmpty()
        val remappedSpeakers = speakers.entries.associate { (oldNodeId, assistantId) ->
            (nodeIds[oldNodeId] ?: oldNodeId) to assistantId
        }
        return JsonObject(root.toMutableMap().apply {
            this["id"] = JsonPrimitive(newConversationId)
            this["messageNodes"] = JsonArray(newNodes)
            this["speakerMap"] = JsonObject(remappedSpeakers)
        })
    }

    private fun isSafeEntryName(name: String): Boolean {
        if (name.isBlank() || name.startsWith("/") || name.contains('\\') || name.contains('\u0000')) {
            return false
        }
        return name.split('/').all { it.isNotBlank() && it != "." && it != ".." }
    }

    private fun safeFileName(name: String): String {
        val cleaned = name.substringAfterLast('/').substringAfterLast('\\')
            .replace(Regex("[^A-Za-z0-9._-]"), "_")
            .trim('.', '_')
            .take(100)
        return cleaned.ifBlank { "attachment.bin" }
    }

    private fun readEntry(zip: ZipFile, entry: ZipEntry?, limit: Long): ByteArray {
        val actual = entry ?: error("Conversation archive is missing a required entry")
        require(actual.size < 0 || actual.size <= limit) { "Archive entry is too large: ${actual.name}" }
        return zip.getInputStream(actual).use { input ->
            ByteArrayOutputStream().use { output ->
                copyLimited(input, output, limit)
                output.toByteArray()
            }
        }
    }

    private fun copyLimited(input: InputStream, output: OutputStream, limit: Long): Long {
        val buffer = ByteArray(DEFAULT_BUFFER_SIZE)
        var total = 0L
        while (true) {
            val count = input.read(buffer)
            if (count < 0) break
            total += count
            require(total <= limit) { "Archive data exceeds the size limit" }
            output.write(buffer, 0, count)
        }
        return total
    }

    private fun copyAndDigest(
        input: InputStream,
        output: OutputStream,
        limit: Long,
    ): Pair<Long, String> {
        val digest = MessageDigest.getInstance("SHA-256")
        val buffer = ByteArray(DEFAULT_BUFFER_SIZE)
        var total = 0L
        while (true) {
            val count = input.read(buffer)
            if (count < 0) break
            total += count
            require(total <= limit) { "Attachment exceeds the size limit" }
            output.write(buffer, 0, count)
            digest.update(buffer, 0, count)
        }
        return total to digest.digest().joinToString("") { "%02x".format(it.toInt() and 0xff) }
    }

    private fun sha256(bytes: ByteArray): String =
        MessageDigest.getInstance("SHA-256").digest(bytes).joinToString("") { "%02x".format(it.toInt() and 0xff) }
}
