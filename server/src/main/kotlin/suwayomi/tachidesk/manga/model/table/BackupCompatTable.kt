package suwayomi.tachidesk.manga.model.table

/*
 * Copyright (C) Contributors to the Suwayomi project
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/. */

import org.jetbrains.exposed.v1.core.ReferenceOption
import org.jetbrains.exposed.v1.core.dao.id.IntIdTable
import suwayomi.tachidesk.global.model.table.UserAccountTable

/**
 * fork: backup data of other clients (Komikku/TachiyomiSY) that Suwayomi does not apply, kept per user so a restore
 * followed by an export loses nothing. [payload] is the base64 protobuf of the kind's compat message.
 */
object BackupCompatTable : IntIdTable("FORK_BACKUP_COMPAT") {
    val user = reference("user_id", UserAccountTable, ReferenceOption.CASCADE)
    val kind = varchar("kind", 32)

    /** sha-256 of the item's identity, which can be longer than an index allows */
    val keyHash = varchar("key_hash", 64)
    val payload = text("payload")

    init {
        uniqueIndex(user, kind, keyHash)
    }
}
