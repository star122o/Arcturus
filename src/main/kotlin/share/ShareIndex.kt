package share

import config.ShareConfig
import config.ShareVisibility
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withContext
import protocol.peer.SharedFileListResponse
import java.io.File
import java.nio.file.*
import java.util.*

data class SharedFile(val virtualPath: String, val size: Long, val visibility: ShareVisibility)
data class ShareStats(val folders: Int, val files: Int)

class ShareIndex(private val config: ShareConfig) {
    private val mutex = Mutex()

    @Volatile
    private var indexedFiles: List<SharedFile>? = null

    @Volatile
    private var indexedStats = ShareStats(0, 0)

    val stats: ShareStats
        get() = indexedStats

    private val excludedMatchers: List<PathMatcher> = config.excludedPatterns.mapNotNull { pattern ->
        val qualified = when {
            pattern.startsWith("glob:") -> pattern
            pattern.startsWith("regex:") -> pattern
            else -> "glob:$pattern"
        }

        runCatching { FileSystems.getDefault().getPathMatcher(qualified) }.getOrNull()
    }

    suspend fun sharedFileList(): SharedFileListResponse {
        val snapshot = getIndex()

        val folders = snapshot.mapNotNull { file ->
            val separator = file.virtualPath.lastIndexOf('\\')
            if (separator < 0) return@mapNotNull null

            val folder = file.virtualPath.substring(0, separator)
            val name = file.virtualPath.substring(separator + 1)

            folder to SharedFileListResponse.FileEntry(
                name = name,
                size = file.size
            )
        }.groupBy(
            keySelector = { it.first },
            valueTransform = { it.second }
        ).map { (folder, files) ->
            SharedFileListResponse.Folder(path = folder, files)
        }.sortedBy { it.path.lowercase(Locale.ROOT) }

        return SharedFileListResponse(folders)
    }

    suspend fun refresh(): Int = withContext(Dispatchers.IO) {
        mutex.withLock {
            val files = buildIndex()
            indexedFiles = files

            val folders = files.mapNotNull { file ->
                file.virtualPath.substringBeforeLast('\\', "")
                    .takeIf(String::isNotBlank)
            }.toSet().size

            indexedStats = ShareStats(folders = folders, files = files.size)

            files.size
        }
    }

    suspend fun search(query: String): List<SharedFile> {
        val terms = query.trim()
            .lowercase(Locale.ROOT)
            .split(Regex("\\s+"))
            .filter(String::isNotBlank)

        if (terms.isEmpty()) return emptyList()

        val snapshot = getIndex()

        return withContext(Dispatchers.Default) {
            snapshot.asSequence()
                .filter { file ->
                    val path = file.virtualPath.lowercase(Locale.ROOT)
                    terms.all(path::contains)
                }
                .take(MAX_RESULTS)
                .toList()
        }
    }

    private suspend fun getIndex(): List<SharedFile> {
        indexedFiles?.let { return it }

        return withContext(Dispatchers.IO) {
            mutex.withLock {
                indexedFiles ?: buildIndex().also {
                    indexedFiles = it
                }
            }
        }
    }

    private fun buildIndex(): List<SharedFile> {
        val entries = mutableListOf<SharedFile>()

        for (directory in config.sharedDirectories) {
            if (directory.visibility != ShareVisibility.PUBLIC) continue
            val root = directory.path.toAbsolutePath().normalize()
            if (!Files.isDirectory(root, LinkOption.NOFOLLOW_LINKS)) continue

            runCatching {
                Files.walk(root).use { paths ->
                    paths.filter { path ->
                        Files.isRegularFile(path, LinkOption.NOFOLLOW_LINKS) && !Files.isSymbolicLink(path)
                    }.forEach { path ->
                        val relative = root.relativize(path)

                        if (isExcluded(path, relative)) {
                            return@forEach
                        }

                        val size = runCatching {
                            Files.size(path)
                        }.getOrNull() ?: return@forEach

                        val relativeName = relative.toString()
                            .replace(
                                File.separatorChar,
                                '\\'
                            ) // legacy compatibility or smt idk coz soulseek be old af cuh
                            .replace('/', '\\') // failsafe if the oen above didn't catch it

                        val virtualName = directory.virtualName.trim('/', '\\')

                        val virtualPath =
                            listOf(virtualName, relativeName).filter(String::isNotBlank).joinToString("\\")

                        entries += SharedFile(
                            virtualPath,
                            size,
                            visibility = TODO()
                        )
                    }
                }
            }
        }

        return entries.sortedBy { it.virtualPath.lowercase(Locale.ROOT) }
    }

    private fun isExcluded(
        absolutePath: Path,
        relativePath: Path
    ): Boolean {
        return excludedMatchers.any { matcher ->
            matcher.matches(absolutePath) || matcher.matches(absolutePath.fileName) || matcher.matches(relativePath) || matcher.matches(
                relativePath.fileName
            )
        }
    }

    companion object {
        private const val MAX_RESULTS = 50
    }
}