/*
 * Copyright (C) Contributors to the Suwayomi project
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/. */

package suwayomi.tachidesk.graphql.dataLoaders

import com.expediagroup.graphql.dataloader.KotlinDataLoader
import graphql.GraphQLContext
import org.dataloader.DataLoader
import org.dataloader.DataLoaderFactory
import org.jetbrains.exposed.v1.core.Slf4jSqlDebugLogger
import org.jetbrains.exposed.v1.core.and
import org.jetbrains.exposed.v1.core.count
import org.jetbrains.exposed.v1.core.eq
import org.jetbrains.exposed.v1.core.innerJoin
import org.jetbrains.exposed.v1.jdbc.select
import org.jetbrains.exposed.v1.jdbc.selectAll
import org.jetbrains.exposed.v1.jdbc.transactions.transaction
import suwayomi.tachidesk.graphql.server.getAttribute
import suwayomi.tachidesk.graphql.server.primitives.inIds
import suwayomi.tachidesk.graphql.types.CategoryNodeList
import suwayomi.tachidesk.graphql.types.CategoryNodeList.Companion.toNodeList
import suwayomi.tachidesk.graphql.types.CategoryType
import suwayomi.tachidesk.manga.impl.Category
import suwayomi.tachidesk.manga.model.table.CategoryMangaTable
import suwayomi.tachidesk.manga.model.table.CategoryTable
import suwayomi.tachidesk.manga.model.table.MangaUserTable
import suwayomi.tachidesk.server.JavalinSetup
import suwayomi.tachidesk.server.JavalinSetup.future
import suwayomi.tachidesk.server.user.requireUser

class CategoryDataLoader : KotlinDataLoader<Int, CategoryType> {
    override val dataLoaderName = "CategoryDataLoader"

    override fun getDataLoader(graphQLContext: GraphQLContext): DataLoader<Int, CategoryType> =
        DataLoaderFactory.newDataLoader { ids ->
            future {
                val userId = graphQLContext.getAttribute(JavalinSetup.Attribute.TachideskUser).requireUser()
                transaction {
                    addLogger(Slf4jSqlDebugLogger)
                    val categories =
                        CategoryTable
                            .selectAll()
                            .where { CategoryTable.id inIds ids and (CategoryTable.user eq userId) }
                            .associateBy { it[CategoryTable.id].value }
                    ids.map { categories[it]?.let { row -> CategoryType(row) } }
                }
            }
        }
}

class CategoriesForMangaDataLoader : KotlinDataLoader<Int, CategoryNodeList> {
    override val dataLoaderName = "CategoriesForMangaDataLoader"

    override fun getDataLoader(graphQLContext: GraphQLContext): DataLoader<Int, CategoryNodeList> =
        DataLoaderFactory.newDataLoader<Int, CategoryNodeList> { ids ->
            future {
                val userId = graphQLContext.getAttribute(JavalinSetup.Attribute.TachideskUser).requireUser()
                transaction {
                    addLogger(Slf4jSqlDebugLogger)
                    val itemsByRef =
                        CategoryMangaTable
                            .innerJoin(
                                CategoryTable,
                                onColumn = { CategoryMangaTable.category },
                                otherColumn = { CategoryTable.id },
                                additionalConstraint = { CategoryTable.user eq userId },
                            ).selectAll()
                            .where {
                                CategoryMangaTable.manga inIds ids and
                                    (CategoryMangaTable.user eq userId)
                            }.map { Pair(it[CategoryMangaTable.manga].value, CategoryType(it)) }
                            .groupBy { it.first }
                            .mapValues { it.value.map { pair -> pair.second } }
                    ids.map { (itemsByRef[it] ?: emptyList()).toNodeList() }
                }
            }
        }
}

class CategoryCountForMangaDataLoader : KotlinDataLoader<Int, Int> {
    override val dataLoaderName = "CategoryCountForMangaDataLoader"

    override fun getDataLoader(graphQLContext: GraphQLContext): DataLoader<Int, Int> =
        DataLoaderFactory.newDataLoader { ids ->
            future {
                val userId = graphQLContext.getAttribute(JavalinSetup.Attribute.TachideskUser).requireUser()
                transaction {
                    addLogger(Slf4jSqlDebugLogger)
                    val count = CategoryMangaTable.id.count()
                    val countByMangaId =
                        CategoryMangaTable
                            .innerJoin(
                                CategoryTable,
                                onColumn = { CategoryMangaTable.category },
                                otherColumn = { CategoryTable.id },
                                additionalConstraint = { CategoryTable.user eq userId },
                            ).select(CategoryMangaTable.manga, count)
                            .where {
                                CategoryMangaTable.manga inIds ids and
                                    (CategoryMangaTable.user eq userId)
                            }.groupBy(CategoryMangaTable.manga)
                            .associate { it[CategoryMangaTable.manga].value to it[count].toInt() }
                    ids.map { countByMangaId[it] ?: 0 }
                }
            }
        }
}

/** fork (Komikku port): library manga of a category's whole subtree, each manga counted once */
open class SubtreeMangaCountForCategoryDataLoader(
    /** false: hidden categories (and the subtrees below them) do not contribute, like the library tabs */
    private val includeHidden: Boolean = true,
) : KotlinDataLoader<Int, Int> {
    override val dataLoaderName =
        if (includeHidden) "SubtreeMangaCountForCategoryDataLoader" else "VisibleSubtreeMangaCountForCategoryDataLoader"

    override fun getDataLoader(graphQLContext: GraphQLContext): DataLoader<Int, Int> =
        DataLoaderFactory.newDataLoader { ids ->
            future {
                val userId = graphQLContext.getAttribute(JavalinSetup.Attribute.TachideskUser).requireUser()
                val defaultCategoryId = Category.getDefaultCategoryId(userId)
                val tree = Category.getCategoryTree(userId)
                val hiddenIds =
                    if (includeHidden) {
                        emptySet()
                    } else {
                        transaction {
                            CategoryTable
                                .select(CategoryTable.id)
                                .where { (CategoryTable.user eq userId) and (CategoryTable.hidden eq true) }
                                .mapTo(HashSet()) { it[CategoryTable.id].value }
                        }
                    }
                val subtrees =
                    ids.associateWith { id ->
                        (setOf(id) + tree.descendants(id)).filterNot { member ->
                            member in hiddenIds || tree.ancestors(member).takeWhile { it != tree.parentOf(id) }.any { it in hiddenIds }
                        }
                    }
                val allCategoryIds =
                    subtrees.values
                        .flatten()
                        .filter { it != defaultCategoryId }
                        .toSet()
                // two plain queries and an intersection: joining them made H2 pick a plan that took minutes
                // on a library of tens of thousands of entries
                val mangaByCategory =
                    transaction {
                        val libraryMangaIds =
                            MangaUserTable
                                .select(MangaUserTable.manga)
                                .where { (MangaUserTable.user eq userId) and (MangaUserTable.inLibrary eq true) }
                                .mapTo(HashSet()) { it[MangaUserTable.manga].value }
                        CategoryMangaTable
                            .select(CategoryMangaTable.category, CategoryMangaTable.manga)
                            .where { (CategoryMangaTable.category inIds allCategoryIds) and (CategoryMangaTable.user eq userId) }
                            .map { it[CategoryMangaTable.category].value to it[CategoryMangaTable.manga].value }
                            .filter { (_, manga) -> manga in libraryMangaIds }
                            .groupBy({ it.first }, { it.second })
                    }
                ids.map { id ->
                    if (id == defaultCategoryId) {
                        Category.getCategorySize(userId, id)
                    } else {
                        subtrees.getValue(id).flatMapTo(HashSet()) { mangaByCategory[it].orEmpty() }.size
                    }
                }
            }
        }
}

/** fork: [SubtreeMangaCountForCategoryDataLoader] without hidden categories */
class VisibleSubtreeMangaCountForCategoryDataLoader : SubtreeMangaCountForCategoryDataLoader(includeHidden = false)
