package suwayomi.tachidesk.graphql.types

/*
 * Copyright (C) Contributors to the Suwayomi project
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/. */

import eu.kanade.tachiyomi.source.model.FilterList
import suwayomi.tachidesk.manga.impl.SourceCategories
import suwayomi.tachidesk.manga.impl.savedsearch.SavedSearches
import eu.kanade.tachiyomi.source.model.Filter as SourceFilter

data class SourceCategoryType(
    val id: Int,
    val name: String,
    val order: Int,
    val sources: List<Long>,
)

fun SourceCategories.Item.toType() = SourceCategoryType(id, name, order, sources)

data class SavedSearchType(
    val id: Int,
    val source: Long,
    val name: String,
    val query: String?,
    val order: Int,
)

fun SavedSearches.Item.toType() = SavedSearchType(id, source, name, query, order)

data class FeedType(
    val id: Int,
    val source: Long,
    val global: Boolean,
    val savedSearchId: Int?,
    val order: Int,
)

fun suwayomi.tachidesk.manga.impl.savedsearch.Feeds.Item.toType() = FeedType(id, source, global, savedSearchId, order)

/** What a restored filter list changed from the default one, as the changes a client sends to search with them. */
@Suppress("UNCHECKED_CAST")
fun differencesOf(
    defaults: FilterList,
    restored: FilterList,
): List<FilterChange> =
    buildList {
        restored.forEachIndexed { position, filter ->
            val base = defaults.getOrNull(position) ?: return@forEachIndexed
            when (filter) {
                is SourceFilter.Select<*> -> {
                    if (filter.state !=
                        (base as SourceFilter.Select<*>).state
                    ) {
                        add(FilterChange(position, selectState = filter.state))
                    }
                }

                is SourceFilter.Text -> {
                    if (filter.state !=
                        (base as SourceFilter.Text).state
                    ) {
                        add(FilterChange(position, textState = filter.state))
                    }
                }

                is SourceFilter.CheckBox -> {
                    if (filter.state !=
                        (base as SourceFilter.CheckBox).state
                    ) {
                        add(FilterChange(position, checkBoxState = filter.state))
                    }
                }

                is SourceFilter.TriState -> {
                    if (filter.state !=
                        (base as SourceFilter.TriState).state
                    ) {
                        add(FilterChange(position, triState = triStateOf(filter.state)))
                    }
                }

                is SourceFilter.Group<*> -> {
                    val baseChildren = (base as SourceFilter.Group<Any?>).state
                    (filter as SourceFilter.Group<Any?>).state.forEachIndexed { child, value ->
                        childChange(child, value, baseChildren.getOrNull(child))?.let { add(FilterChange(position, groupChange = it)) }
                    }
                }

                is SourceFilter.Sort -> {
                    val selection = filter.state
                    if (selection != null && selection != (base as SourceFilter.Sort).state) {
                        add(FilterChange(position, sortState = SortFilter.SortSelection(selection)))
                    }
                }

                else -> {
                    Unit
                }
            }
        }
    }

private fun triStateOf(state: Int) =
    when (state) {
        SourceFilter.TriState.STATE_INCLUDE -> TriState.INCLUDE
        SourceFilter.TriState.STATE_EXCLUDE -> TriState.EXCLUDE
        else -> TriState.IGNORE
    }

private fun childChange(
    position: Int,
    value: Any?,
    original: Any?,
): FilterChange? =
    when (value) {
        is SourceFilter.CheckBox -> {
            if (value.state !=
                (original as? SourceFilter.CheckBox)?.state
            ) {
                FilterChange(position, checkBoxState = value.state)
            } else {
                null
            }
        }

        is SourceFilter.TriState -> {
            if (value.state !=
                (original as? SourceFilter.TriState)?.state
            ) {
                FilterChange(position, triState = triStateOf(value.state))
            } else {
                null
            }
        }

        is SourceFilter.Text -> {
            if (value.state !=
                (original as? SourceFilter.Text)?.state
            ) {
                FilterChange(position, textState = value.state)
            } else {
                null
            }
        }

        is SourceFilter.Select<*> -> {
            if (value.state !=
                (original as? SourceFilter.Select<*>)?.state
            ) {
                FilterChange(position, selectState = value.state)
            } else {
                null
            }
        }

        else -> {
            null
        }
    }
