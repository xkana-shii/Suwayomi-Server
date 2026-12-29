package suwayomi.tachidesk.graphql.mutations

import com.expediagroup.graphql.generator.annotations.GraphQLIgnore
import suwayomi.tachidesk.graphql.directives.RequireAuth
import suwayomi.tachidesk.graphql.types.FilterChange
import suwayomi.tachidesk.graphql.types.SavedSearchType
import suwayomi.tachidesk.graphql.types.SourceCategoryType
import suwayomi.tachidesk.graphql.types.toType
import suwayomi.tachidesk.graphql.types.updateFilterList
import suwayomi.tachidesk.manga.impl.SourceCategories
import suwayomi.tachidesk.manga.impl.savedsearch.SavedSearches
import suwayomi.tachidesk.manga.impl.util.source.GetSource.getSourceOrStub

/** fork (Komikku port): groups of sources and the searches saved for a source. */
class SourceOrganizationMutation {
    data class CreateSourceCategoryInput(
        val clientMutationId: String? = null,
        val name: String,
        val sources: List<Long> = emptyList(),
    )

    data class SourceCategoryPayload(
        val clientMutationId: String? = null,
        val category: SourceCategoryType?,
    )

    @RequireAuth
    fun createSourceCategory(
        @GraphQLIgnore
        userId: Int,
        input: CreateSourceCategoryInput,
    ): SourceCategoryPayload =
        SourceCategoryPayload(input.clientMutationId, SourceCategories.create(userId, input.name, input.sources).toType())

    data class UpdateSourceCategoryInput(
        val clientMutationId: String? = null,
        val id: Int,
        val name: String? = null,
        val sources: List<Long>? = null,
    )

    @RequireAuth
    fun updateSourceCategory(
        @GraphQLIgnore
        userId: Int,
        input: UpdateSourceCategoryInput,
    ): SourceCategoryPayload =
        SourceCategoryPayload(input.clientMutationId, SourceCategories.update(userId, input.id, input.name, input.sources)?.toType())

    data class DeleteSourceCategoryInput(
        val clientMutationId: String? = null,
        val id: Int,
    )

    data class DeleteSourceCategoryPayload(
        val clientMutationId: String? = null,
        val categories: List<SourceCategoryType>,
    )

    @RequireAuth
    fun deleteSourceCategory(
        @GraphQLIgnore
        userId: Int,
        input: DeleteSourceCategoryInput,
    ): DeleteSourceCategoryPayload {
        SourceCategories.delete(userId, input.id)
        return DeleteSourceCategoryPayload(input.clientMutationId, SourceCategories.list(userId).map { it.toType() })
    }

    data class ReorderSourceCategoriesInput(
        val clientMutationId: String? = null,
        val ids: List<Int>,
    )

    @RequireAuth
    fun reorderSourceCategories(
        @GraphQLIgnore
        userId: Int,
        input: ReorderSourceCategoriesInput,
    ): DeleteSourceCategoryPayload {
        SourceCategories.reorder(userId, input.ids)
        return DeleteSourceCategoryPayload(input.clientMutationId, SourceCategories.list(userId).map { it.toType() })
    }

    data class SaveSearchInput(
        val clientMutationId: String? = null,
        val source: Long,
        val name: String,
        val query: String? = null,
        val filters: List<FilterChange>? = null,
    )

    data class SaveSearchPayload(
        val clientMutationId: String? = null,
        val search: SavedSearchType,
    )

    @RequireAuth
    suspend fun saveSearch(
        @GraphQLIgnore
        userId: Int,
        input: SaveSearchInput,
    ): SaveSearchPayload {
        require(input.name.isNotBlank()) { "A saved search needs a name" }
        val list = updateFilterList(getSourceOrStub(input.source), input.filters)
        return SaveSearchPayload(
            input.clientMutationId,
            SavedSearches.save(userId, input.source, input.name.trim(), input.query, list).toType(),
        )
    }

    data class DeleteSavedSearchInput(
        val clientMutationId: String? = null,
        val id: Int,
    )

    data class DeleteSavedSearchPayload(
        val clientMutationId: String? = null,
        val deleted: Boolean,
    )

    @RequireAuth
    fun deleteSavedSearch(
        @GraphQLIgnore
        userId: Int,
        input: DeleteSavedSearchInput,
    ): DeleteSavedSearchPayload = DeleteSavedSearchPayload(input.clientMutationId, SavedSearches.delete(userId, input.id))

    data class ReorderSavedSearchesInput(
        val clientMutationId: String? = null,
        val source: Long,
        val ids: List<Int>,
    )

    data class ReorderSavedSearchesPayload(
        val clientMutationId: String? = null,
        val searches: List<SavedSearchType>,
    )

    @RequireAuth
    fun reorderSavedSearches(
        @GraphQLIgnore
        userId: Int,
        input: ReorderSavedSearchesInput,
    ): ReorderSavedSearchesPayload {
        SavedSearches.reorder(userId, input.source, input.ids)
        return ReorderSavedSearchesPayload(input.clientMutationId, SavedSearches.list(userId, input.source).map { it.toType() })
    }

    data class AddFeedInput(
        val clientMutationId: String? = null,
        val source: Long,
        val global: Boolean = true,
        val savedSearchId: Int? = null,
    )

    data class FeedPayload(
        val clientMutationId: String? = null,
        val feed: suwayomi.tachidesk.graphql.types.FeedType,
    )

    @RequireAuth
    fun addFeed(
        @GraphQLIgnore
        userId: Int,
        input: AddFeedInput,
    ): FeedPayload =
        FeedPayload(
            input.clientMutationId,
            suwayomi.tachidesk.manga.impl.savedsearch.Feeds
                .add(userId, input.source, input.global, input.savedSearchId)
                .toType(),
        )

    data class DeleteFeedInput(
        val clientMutationId: String? = null,
        val id: Int,
    )

    data class DeleteFeedPayload(
        val clientMutationId: String? = null,
        val feeds: List<suwayomi.tachidesk.graphql.types.FeedType>,
    )

    @RequireAuth
    fun deleteFeed(
        @GraphQLIgnore
        userId: Int,
        input: DeleteFeedInput,
    ): DeleteFeedPayload {
        suwayomi.tachidesk.manga.impl.savedsearch.Feeds
            .delete(userId, input.id)
        return DeleteFeedPayload(
            input.clientMutationId,
            suwayomi.tachidesk.manga.impl.savedsearch.Feeds
                .list(userId)
                .map { it.toType() },
        )
    }

    data class ReorderFeedsInput(
        val clientMutationId: String? = null,
        val ids: List<Int>,
    )

    @RequireAuth
    fun reorderFeeds(
        @GraphQLIgnore
        userId: Int,
        input: ReorderFeedsInput,
    ): DeleteFeedPayload {
        suwayomi.tachidesk.manga.impl.savedsearch.Feeds
            .reorder(userId, input.ids)
        return DeleteFeedPayload(
            input.clientMutationId,
            suwayomi.tachidesk.manga.impl.savedsearch.Feeds
                .list(userId)
                .map { it.toType() },
        )
    }
}
