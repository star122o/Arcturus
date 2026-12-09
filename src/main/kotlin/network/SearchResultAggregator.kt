package network

import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.flow.update
import protocol.peer.FileSearchResult

class SearchResultAggregator {
    private val _results = MutableStateFlow<Map<Int, List<FileSearchResult>>>(emptyMap())
    val results = _results.asStateFlow()

    fun begin(token: Int) {
        _results.update { current -> current + (token to emptyList()) }
    }

    fun add(response: FileSearchResult) {
        _results.update { current ->
            val existing = current[response.token].orEmpty()

            val index = existing.indexOfFirst {
                it.username.equals(response.username, ignoreCase = true)
            }

            if (index == -1) {
                current + (response.token to (existing + response))
            } else {
                val previous = existing[index]
                val merged =
                    previous.copy(
                        files =
                            (previous.files + response.files).distinctBy { it.path.lowercase() },
                        privateFiles =
                            (previous.privateFiles + response.privateFiles).distinctBy {
                                it.path.lowercase()
                            },
                    )

                current + (response.token to existing.toMutableList().apply { set(index, merged) })
            }
        }
    }

    fun clear(token: Int) {
        _results.update { it - token }
    }

    fun clearAll() {
        _results.value = emptyMap()
    }
}
