package protocol.server

import protocol.ByteReader
import protocol.ByteWriter
import protocol.Message
import protocol.MessageDecoder
import protocol.OutgoingMessage

data class Recommendation(
    val item: String,
    val score: Int,
)

data class SimilarUser(
    val username: String,
    val rating: Long,
)

data class UserInterests(
    val username: String,
    val liked: List<String>,
    val hated: List<String>,
)

// 51, 52, 117, 118

data class AddLikeThing(val item: String) : OutgoingMessage {
    override val code: Int
        get() = 51

    override fun write(writer: ByteWriter) {
        writer.writeString(item)
    }
}

data class RemoveThingLike(val item: String) : OutgoingMessage {
    override val code: Int
        get() = 52

    override fun write(writer: ByteWriter) {
        writer.writeString(item)
    }
}

data class AddThingHate(val item: String) : OutgoingMessage {
    override val code: Int
        get() = 117

    override fun write(writer: ByteWriter) {
        writer.writeString(item)
    }
}

data class RemoveThingHate(val item: String) : OutgoingMessage {
    override val code: Int
        get() = 118

    override fun write(writer: ByteWriter) {
        writer.writeString(item)
    }
}

// code 54: recomendations

object GetRecommendations : OutgoingMessage {
    override val code: Int
        get() = 54

    override fun write(writer: ByteWriter) {}
}

data class Recommendations(
    val liked: List<Recommendation>,
    val hated: List<Recommendation>,
) : Message {
    override val code: Int
        get() = 54

    object Decoder : MessageDecoder<Recommendations> {
        override val code: Int
            get() = 54

        override fun decode(reader: ByteReader): Recommendations {
            fun readItems(): List<Recommendation> {
                val count = reader.readInt()

                require(count in 0..100000) { "Invalid recommendation count: $count" }

                return List(count) {
                    Recommendation(
                        item = reader.readString(),
                        score = reader.readInt(),
                    )
                }
            }

            return Recommendations(
                liked = readItems(),
                hated = readItems(),
            )
        }
    }
}

// code 56: global recommendations

object GetGlobalRecommendations : OutgoingMessage {
    override val code: Int
        get() = 56

    override fun write(writer: ByteWriter) {}
}

data class GlobalRecommendations(
    val liked: List<Recommendation>,
    val hated: List<Recommendation>,
) : Message {
    override val code: Int
        get() = 56

    object Decoder : MessageDecoder<GlobalRecommendations> {
        override val code: Int
            get() = 56

        override fun decode(reader: ByteReader): GlobalRecommendations {
            fun readItems(): List<Recommendation> {
                val count = reader.readInt()

                require(count in 0..100000) { "Invalid recommendation count: $count" }

                return List(count) {
                    Recommendation(item = reader.readString(), score = reader.readInt())
                }
            }

            return GlobalRecommendations(
                liked = readItems(),
                hated = readItems(),
            )
        }
    }
}

// 57: user interests

data class GetUserInterests(val username: String) : OutgoingMessage {
    override val code: Int
        get() = 57

    override fun write(writer: ByteWriter) {
        writer.writeString(username)
    }
}

data class UserInterestsResponse(
    override val code: Int = 57,
    val interests: UserInterests,
) : Message {
    object Decoder : MessageDecoder<UserInterestsResponse> {
        override val code: Int
            get() = 57

        override fun decode(reader: ByteReader): UserInterestsResponse {
            val username = reader.readString()

            fun readItems(): List<String> {
                val count = reader.readInt()
                require(count in 0..100000) { "Invalid interest count: $count" }
                return List(count) { reader.readString() }
            }

            return UserInterestsResponse(
                interests = UserInterests(username, readItems(), readItems()),
            )
        }
    }
}

// code 110: similar users

object GetSimilarUsers : OutgoingMessage {
    override val code: Int
        get() = 110

    override fun write(writer: ByteWriter) {}
}

data class SimilarUsers(val users: List<SimilarUser>) : Message {
    override val code: Int
        get() = 110

    object Decoder : MessageDecoder<SimilarUsers> {
        override val code: Int
            get() = 110

        override fun decode(reader: ByteReader): SimilarUsers {
            val count = reader.readInt()

            require(count in 0..100000) { "Invalid similar-user count: $count" }
            return SimilarUsers(
                List(count) {
                    SimilarUser(
                        username = reader.readString(),
                        rating = reader.readInt().toUInt().toLong(),
                    )
                },
            )
        }
    }
}

// code 111: item recommendations

data class GetItemRecommendations(val item: String) : OutgoingMessage {
    override val code: Int
        get() = 111

    override fun write(writer: ByteWriter) {
        writer.writeString(item)
    }
}

data class ItemRecommendations(
    val item: String,
    val recommendations: List<Recommendation>,
) : Message {
    override val code: Int
        get() = 111

    object Decoder : MessageDecoder<ItemRecommendations> {
        override val code: Int
            get() = 111

        override fun decode(reader: ByteReader): ItemRecommendations {
            val item = reader.readString()
            val count = reader.readInt()

            require(count in 0..100000) { "Invalid item-recommendation count" }

            return ItemRecommendations(
                item = item,
                recommendations =
                    List(count) {
                        Recommendation(
                            item = reader.readString(),
                            score = reader.readInt(),
                        )
                    },
            )
        }
    }
}

// code 112: item similar users

data class GetItemSimilarUsers(val item: String) : OutgoingMessage {
    override val code: Int
        get() = 112

    override fun write(writer: ByteWriter) {
        writer.writeString(item)
    }
}

data class ItemSimilarUsers(
    val item: String,
    val users: List<String>,
) : Message {
    override val code: Int
        get() = 112

    object Decoder : MessageDecoder<ItemSimilarUsers> {
        override val code: Int
            get() = 112

        override fun decode(reader: ByteReader): ItemSimilarUsers {
            val item = reader.readString()
            val count = reader.readInt()

            require(count in 0..100000) { "Invalid item-similar-user count: $count" }

            return ItemSimilarUsers(
                item = item,
                users = List(count) { reader.readString() },
            )
        }
    }
}
