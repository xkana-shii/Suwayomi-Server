package suwayomi.tachidesk.manga.impl.metadata

interface MetadataProvider {
    val name: String

    suspend fun search(
        query: String,
        author: String? = null,
    ): List<MetadataSearchResult>

    suspend fun getDetails(externalId: String): MetadataDetails
}

data class MetadataSearchResult(
    val externalId: String,
    val title: String,
    val author: String?,
    val coverUrl: String?,
    val year: Int?,
    val description: String?,
)

data class MetadataDetails(
    val title: String?,
    val author: String?,
    val artist: String?,
    val description: String?,
    val genre: List<String>?,
    val status: Int?,
    val coverUrl: String?,
    /** The series' other titles (English, original and romanized), null when the site has none */
    val altTitles: List<String>? = null,
    /** The site's average score from 0 to 100 */
    val score: Int? = null,
    /** 0 everyone, 1 teen, 2 mature, 3 adults */
    val contentRating: Int? = null,
    val originalLanguage: String? = null,
)
