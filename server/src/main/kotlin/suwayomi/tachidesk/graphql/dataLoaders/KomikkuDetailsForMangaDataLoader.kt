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
import org.jetbrains.exposed.v1.jdbc.select
import org.jetbrains.exposed.v1.jdbc.transactions.transaction
import suwayomi.tachidesk.graphql.server.getAttribute
import suwayomi.tachidesk.graphql.server.primitives.inIds
import suwayomi.tachidesk.graphql.types.MangaKomikkuDetailsType
import suwayomi.tachidesk.manga.impl.MangaSourceDetails
import suwayomi.tachidesk.manga.impl.backup.proto.BackupCompatStore
import suwayomi.tachidesk.manga.model.table.MangaTable
import suwayomi.tachidesk.server.JavalinSetup
import suwayomi.tachidesk.server.JavalinSetup.future
import suwayomi.tachidesk.server.user.requireUser

/** fork (Komikku port): the Komikku details of manga, read in one batch from the store a restore or sync fills */
class KomikkuDetailsForMangaDataLoader : KotlinDataLoader<Int, MangaKomikkuDetailsType> {
    override val dataLoaderName = "KomikkuDetailsForMangaDataLoader"

    override fun getDataLoader(graphQLContext: GraphQLContext): DataLoader<Int, MangaKomikkuDetailsType> =
        DataLoaderFactory.newDataLoader { ids ->
            future {
                val userId = graphQLContext.getAttribute(JavalinSetup.Attribute.TachideskUser).requireUser()
                transaction {
                    val keyById =
                        MangaTable
                            .select(MangaTable.id, MangaTable.sourceReference, MangaTable.url)
                            .where { MangaTable.id inIds ids }
                            .associate {
                                it[MangaTable.id].value to
                                    BackupCompatStore.mangaKey(it[MangaTable.sourceReference], it[MangaTable.url])
                            }
                    val compat = BackupCompatStore.getManga(userId, keyById.values)
                    val source = MangaSourceDetails.load(ids)
                    ids.map { MangaKomikkuDetailsType.of(it, keyById[it]?.let(compat::get), source[it]) }
                }
            }
        }
}
