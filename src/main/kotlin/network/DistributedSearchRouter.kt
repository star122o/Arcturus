package network

import java.util.concurrent.ConcurrentHashMap
import kotlinx.coroutines.flow.MutableSharedFlow
import kotlinx.coroutines.flow.asSharedFlow

data class SearchRequest(
    val username: String,
    val token: Int,
    val query: String,
)

class DistributedSearchRouter {
    private val seen = ConcurrentHashMap.newKeySet<String>()
    private val _searchRequests = MutableSharedFlow<SearchRequest>(extraBufferCapacity = 128)
    val searchRequests = _searchRequests.asSharedFlow()

    suspend fun receive(request: SearchRequest): Boolean {
        val key = "${request.username.lowercase()}:${request.token}"

        if (!seen.add(key)) {
            return false
        }

        _searchRequests.emit(request)
        return true
    }

    fun clear() {
        seen.clear()
    }
}
