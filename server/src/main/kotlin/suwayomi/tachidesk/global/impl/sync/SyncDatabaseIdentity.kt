package suwayomi.tachidesk.global.impl.sync

/*
 * Copyright (C) Contributors to the Suwayomi project
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/. */

import org.jetbrains.exposed.v1.core.Table
import org.jetbrains.exposed.v1.jdbc.insert
import org.jetbrains.exposed.v1.jdbc.selectAll
import org.jetbrains.exposed.v1.jdbc.transactions.transaction
import java.util.UUID

/** fork: one row naming this database, so state kept outside of it (the sync cursor) can tell it was replaced */
object SyncDatabaseIdentityTable : Table("FORK_DATABASE_IDENTITY") {
    val id = varchar("id", 36)

    override val primaryKey = PrimaryKey(id)
}

object SyncDatabaseIdentity {
    fun current(): String =
        transaction {
            SyncDatabaseIdentityTable
                .selectAll()
                .firstOrNull()
                ?.get(SyncDatabaseIdentityTable.id)
                ?: UUID.randomUUID().toString().also { created ->
                    SyncDatabaseIdentityTable.insert { it[id] = created }
                }
        }
}
