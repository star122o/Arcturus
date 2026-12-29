package share

import config.ShareConfig
import config.ShareVisibility
import java.io.File
import java.nio.file.*
import java.util.*
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withContext
import protocol.peer.SharedFileListResponse

data class SharedFile(
    val virtualPath: String,
    val size: Long,
    val visibility: ShareVisibility,
    internal val localPath: Path,
    internal val rootPath: Path,
)

data class ShareStats(val folders: Int, val files: Int)

class ShareIndex(private val config: ShareConfig) {
    private val mutex = Mutex()

    @Volatile private var indexedFiles: List<SharedFile>? = null

    @Volatile private var indexedStats = ShareStats(0, 0)

    val stats: ShareStats
        get() = indexedStats

    private val excludedMatchers: List<PathMatcher> =
        config.excludedPatterns.map { pattern ->
            val qualified =
                when {
                    pattern.startsWith("glob:") -> pattern
                    pattern.startsWith("regex:") -> pattern
                    else -> "glob:$pattern"
                }

            try {
                FileSystems.getDefault().getPathMatcher(qualified)
            } catch (e: Exception) {
                throw IllegalArgumentException("Invalid share exclusion pattern '$pattern'", e)
            }
        }

    suspend fun sharedFileList(
        requester: String,
        owner: String,
        buddies: Set<String>,
    ): SharedFileListResponse {
        val accessible =
            getIndex().filter { file ->
                canAccess(file, requester, owner, buddies)
            }

        return SharedFileListResponse(
            folders =
                toFolders(
                    accessible.filter { it.visibility == ShareVisibility.PUBLIC },
                ),
            privateFolders =
                toFolders(
                    accessible.filter { it.visibility == ShareVisibility.BUDDIES_ONLY },
                ),
        )
    }

    suspend fun refresh(): Int =
        withContext(Dispatchers.IO) {
            mutex.withLock {
                val files = buildIndex()
                indexedFiles = files

                val folders =
                    files
                        .mapNotNull { file ->
                            file.virtualPath
                                .substringBeforeLast('\\', "")
                                .takeIf(String::isNotBlank)
                        }
                        .toSet()
                        .size

                indexedStats = ShareStats(folders = folders, files = files.size)

                files.size
            }
        }

    suspend fun search(
        query: String,
        requester: String,
        owner: String,
        buddies: Set<String>,
    ): List<SharedFile> {
        val terms =
            query.trim().lowercase(Locale.ROOT).split(Regex("\\s+")).filter(String::isNotBlank)

        if (terms.isEmpty()) return emptyList()

        val snapshot = getIndex()

        return withContext(Dispatchers.Default) {
            snapshot
                .asSequence()
                .filter { file -> canAccess(file, requester, owner, buddies) }
                .filter { file ->
                    val path = file.virtualPath.lowercase(Locale.ROOT)
                    terms.all(path::contains)
                }
                .take(MAX_RESULTS)
                .toList()
        }
    }

    private suspend fun getIndex(): List<SharedFile> {
        indexedFiles?.let {
            return it
        }

        return withContext(Dispatchers.IO) {
            mutex.withLock {
                indexedFiles
                    ?: buildIndex().also {
                        indexedFiles = it
                    }
            }
        }
    }

    suspend fun resolveFile(
        virtualPath: String,
        requester: String,
        owner: String,
        buddies: Set<String>,
    ): SharedFile? {
        val requested = virtualPath.replace('/', '\\').trimStart('\\')

        if (requested.isBlank()) return null
        if (requested.split('\\').any { it == "." || it == ".." }) return null

        val file =
            getIndex().firstOrNull {
                it.virtualPath.equals(requested, ignoreCase = true) &&
                    canAccess(it, requester, owner, buddies)
            } ?: return null

        return withContext(Dispatchers.IO) {
            runCatching {
                val path = file.localPath
                val root = file.rootPath

                if (Files.isSymbolicLink(path)) return@runCatching null
                if (!Files.isRegularFile(path, LinkOption.NOFOLLOW_LINKS)) return@runCatching null

                val realRoot = root.toRealPath()
                val realPath = path.toRealPath()

                if (!realPath.startsWith(realRoot)) return@runCatching null

                file.copy(size = Files.size(realPath))
            }
                .getOrNull()
        }
    }

    private fun canAccess(
        file: SharedFile,
        requester: String,
        owner: String,
        buddies: Set<String>,
    ): Boolean {
        if (requester.equals(owner, ignoreCase = true)) return false

        return when (file.visibility) {
            ShareVisibility.PUBLIC -> true
            ShareVisibility.BUDDIES_ONLY -> buddies.any { it.equals(requester, ignoreCase = true) }
            ShareVisibility.PRIVATE -> false
        }
    }

    private fun buildIndex(): List<SharedFile> {
        val entries = mutableListOf<SharedFile>()

        for (directory in config.sharedDirectories) {
            val root = directory.path.toAbsolutePath().normalize()
            if (!Files.isDirectory(root, LinkOption.NOFOLLOW_LINKS)) continue

            runCatching {
                Files.walk(root).use { paths ->
                    paths
                        .filter { path ->
                            Files.isRegularFile(path, LinkOption.NOFOLLOW_LINKS) &&
                                !Files.isSymbolicLink(path)
                        }
                        .forEach { path ->
                            val relative = root.relativize(path)

                            if (isExcluded(path, relative)) {
                                return@forEach
                            }

                            val size =
                                runCatching {
                                    Files.size(path)
                                }
                                    .getOrNull() ?: return@forEach

                            val relativeName =
                                relative
                                    .toString()
                                    .replace(
                                        File.separatorChar,
                                        '\\',
                                    ) // legacy compatibility or smt idk coz soulseek be old af cuh
                                    .replace('/', '\\') // failsafe if the oen above didn't catch it

                            val virtualName = directory.virtualName.trim('/', '\\')

                            val virtualPath =
                                listOf(virtualName, relativeName)
                                    .filter(String::isNotBlank)
                                    .joinToString("\\")

                            entries +=
                                SharedFile(
                                    virtualPath,
                                    size,
                                    visibility = directory.visibility,
                                    localPath = path,
                                    rootPath = root,
                                )
                        }
                }
            }
        }

        return entries.sortedBy { it.virtualPath.lowercase(Locale.ROOT) }
    }

    private fun toFolders(files: List<SharedFile>): List<SharedFileListResponse.Folder> {
        return files
            .mapNotNull { file ->
                val separator = file.virtualPath.lastIndexOf('\\')
                val folder = if (separator < 0) "" else file.virtualPath.substring(0, separator)
                val name = if (separator < 0) "" else file.virtualPath.substring(separator + 1)
                if (name.isEmpty()) return@mapNotNull null
                folder to
                    SharedFileListResponse.FileEntry(
                        name,
                        file.size,
                    )
            }
            .groupBy(
                keySelector = { it.first },
                valueTransform = { it.second },
            )
            .map { (folder, entries) ->
                SharedFileListResponse.Folder(
                    folder,
                    entries,
                )
            }
            .sortedBy { it.path.lowercase(Locale.ROOT) }
    }

    private fun isExcluded(
        absolutePath: Path,
        relativePath: Path,
    ): Boolean {
        return excludedMatchers.any { matcher ->
            matcher.matches(absolutePath) ||
                matcher.matches(absolutePath.fileName) ||
                matcher.matches(relativePath) ||
                matcher.matches(
                    relativePath.fileName,
                )
        }
    }

    companion object {
        private const val MAX_RESULTS = 50
    }
}
