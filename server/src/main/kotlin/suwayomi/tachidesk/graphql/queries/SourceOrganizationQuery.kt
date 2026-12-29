package suwayomi.tachidesk.graphql.queries

import com.expediagroup.graphql.generator.annotations.GraphQLIgnore
import suwayomi.tachidesk.graphql.directives.RequireAuth
import suwayomi.tachidesk.graphql.types.FilterChange
import suwayomi.tachidesk.graphql.types.SavedSearchType
import suwayomi.tachidesk.graphql.types.SourceCategoryType
import suwayomi.tachidesk.graphql.types.differencesOf
import suwayomi.tachidesk.graphql.types.toType
import suwayomi.tachidesk.manga.impl.SourceCategories
import suwayomi.tachidesk.manga.impl.savedsearch.SavedSearches

/** fork (Komikku port): groups of sources and the searches saved for a source. */
class SourceOrganizationQuery {
    @RequireAuth
    fun sourceCategories(
        @GraphQLIgnore
        userId: Int,
    ): List<SourceCategoryType> = SourceCategories.list(userId).map { it.toType() }

    @RequireAuth
    fun savedSearches(
        @GraphQLIgnore
        userId: Int,
        source: Long? = null,
    ): List<SavedSearchType> = SavedSearches.list(userId, source).map { it.toType() }

    @RequireAuth
    fun feeds(
        @GraphQLIgnore
        userId: Int,
    ): List<suwayomi.tachidesk.graphql.types.FeedType> =
        suwayomi.tachidesk.manga.impl.savedsearch.Feeds
            .list(userId)
            .map { it.toType() }

    /** The filters of a saved search as changes to the default filters of its source, to search with them. */
    @RequireAuth
    suspend fun savedSearchFilters(
        @GraphQLIgnore
        userId: Int,
        id: Int,
    ): List<FilterChange> {
        val item = SavedSearches.list(userId).firstOrNull { it.id == id } ?: return emptyList()
        val (defaults, restored) = SavedSearches.restored(item) ?: return emptyList()
        return differencesOf(defaults, restored)
    }
}
