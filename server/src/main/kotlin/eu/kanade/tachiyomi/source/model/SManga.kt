@file:Suppress("ktlint:standard:property-naming")

package eu.kanade.tachiyomi.source.model

import kotlinx.serialization.json.JsonObject
import java.io.Serializable

interface SManga : Serializable {
    var url: String

    var title: String

    var thumbnail_url: String?

    var artist: String?

    var author: String?

    var status: Int

    var description: String?

    var genre: String?

    /**
     * Alternative titles of the manga: official translations, romanizations or other titles it is known by.
     *
     * @since tachiyomix 1.7
     */
    var altTitles: List<String>

    /** URL of the manga's banner image, null if the source has none. @since tachiyomix 1.7 */
    var banner: String?

    /** Primary language of the manga as an IETF BCP 47 tag, null is the language of the source. @since tachiyomix 1.7 */
    var language: String?

    /** Language the manga was originally published in as an IETF BCP 47 tag, null if unknown. @since tachiyomix 1.7 */
    var originalLanguage: String?

    /** Age-based content rating, null if unknown. @since tachiyomix 1.7 */
    var contentRating: ContentRating?

    /** Source-provided rating of the manga, null if the source has none. @since tachiyomix 1.7 */
    var rating: Rating?

    /** Links to other sites about the manga. @since tachiyomix 1.7 */
    var externalLinks: List<ExternalLink>

    /** Labelled information about the manga that has no property of its own. @since tachiyomix 1.7 */
    var extraInfo: List<ExtraInfo>

    /** Ids of the manga on trackers, keyed by tracker. @since tachiyomix 1.7 */
    var trackers: Map<Tracker, String>

    /** Counts for the whole manga. @since tachiyomix 1.7 */
    var stats: Stats

    /** Preferred reading mode of the source, null if it provides entries of various modes. @since tachiyomix 1.7 */
    var readingMode: ReadingMode?

    var update_strategy: UpdateStrategy

    var initialized: Boolean

    /**
     * Extra metadata associated with the manga.
     *
     * The JSON object is not visible to users and intended for internal or source-specific
     * purposes. Apps may define their own namespaced keys (e.g., `"mihon.*"`) for sources to populate.
     *
     * This allows apps to attach and ask for custom information without affecting the visible
     * manga data.
     *
     * @since tachiyomix 1.6
     */
    var memo: JsonObject

    fun getGenres(): List<String>? {
        if (genre.isNullOrBlank()) return null
        return genre
            ?.split(", ")
            ?.map { it.trim() }
            ?.filterNot { it.isBlank() }
            ?.distinct()
    }

    fun copy() =
        create().also {
            it.url = url
            it.title = title
            it.artist = artist
            it.author = author
            it.description = description
            it.genre = genre
            it.status = status
            it.thumbnail_url = thumbnail_url
            it.update_strategy = update_strategy
            it.initialized = initialized
            it.altTitles = altTitles
            it.banner = banner
            it.language = language
            it.originalLanguage = originalLanguage
            it.contentRating = contentRating
            it.rating = rating
            it.externalLinks = externalLinks
            it.extraInfo = extraInfo
            it.trackers = trackers
            it.stats = stats
            it.readingMode = readingMode
        }

    /**
     * @property score percentile score between 0 and 100
     * @property votes number of ratings behind [score], null if unknown
     * @since tachiyomix 1.7
     */
    class Rating(
        val score: Int,
        val votes: Int? = null,
    )

    /** @since tachiyomix 1.7 */
    class ExternalLink(
        val label: String,
        val url: String,
        val language: String? = null,
    )

    /** @since tachiyomix 1.7 */
    class ExtraInfo(
        val label: String,
        val value: String,
    )

    /** Trackers a source can give the manga's id for. @since tachiyomix 1.7 */
    enum class Tracker {
        AniList,
        Bangumi,
        Comick,
        Hikka,
        Kitsu,
        MangaBaka,
        MangaUpdates,
        MyAnimeList,
        Shikimori,
        AnimePlanet,
        NovelUpdates,
    }

    /** Counts for a manga, null where the source does not provide one. @since tachiyomix 1.7 */
    data class Stats(
        val views: Long? = null,
        val likes: Long? = null,
        val followers: Long? = null,
    )

    enum class ContentRating {
        Everyone,
        Teen,
        Mature,
        Adults,
    }

    enum class ReadingMode {
        RightToLeft,
        LeftToRight,
        LongStrip,
    }

    companion object {
        const val UNKNOWN = 0
        const val ONGOING = 1
        const val COMPLETED = 2
        const val LICENSED = 3
        const val PUBLISHING_FINISHED = 4
        const val CANCELLED = 5
        const val ON_HIATUS = 6

        fun create(): SManga = SMangaImpl()
    }
}
