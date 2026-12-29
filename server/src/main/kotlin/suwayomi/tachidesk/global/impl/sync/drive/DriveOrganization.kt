package suwayomi.tachidesk.global.impl.sync.drive

import kotlinx.serialization.KSerializer
import kotlinx.serialization.protobuf.ProtoBuf
import suwayomi.tachidesk.manga.impl.backup.proto.models.Backup
import suwayomi.tachidesk.manga.impl.backup.proto.models.BackupDeletedItem
import suwayomi.tachidesk.manga.impl.backup.proto.models.BackupExtensionStore
import suwayomi.tachidesk.manga.impl.backup.proto.models.BackupFeed
import suwayomi.tachidesk.manga.impl.backup.proto.models.BackupSavedSearch
import suwayomi.tachidesk.manga.impl.backup.proto.models.BackupSourceCategory
import suwayomi.tachidesk.manga.impl.savedsearch.Feeds
import java.io.ByteArrayOutputStream
import java.security.MessageDigest

internal const val FIELD_EXTENSION_STORES = 106
internal const val FIELD_SAVED_SEARCHES = 600
internal const val FIELD_SOURCE_CATEGORIES = 602
internal const val FIELD_FEEDS = 610

/** Kinds of deletion Komikku writes for these. */
internal const val TOMBSTONE_EXTENSION_STORE = "ext_store"
internal const val TOMBSTONE_SAVED_SEARCH = "saved_search"
internal const val TOMBSTONE_FEED = "feed"
internal const val TOMBSTONE_SOURCE_CATEGORY = "sy.source_category"

internal fun sourceCategoryKey(uid: Long) = "uid:$uid"

internal fun savedSearchKey(search: BackupSavedSearch) = "${search.name}|${search.source}"

private fun idOf(
    kind: String,
    key: String,
) = "$kind|$key"

/** What the merge made of the extension stores, saved searches and source categories. */
internal class MergedOrganization(
    /** Fields to write to the Drive file, as protobuf messages with their field number. */
    val fields: List<Pair<Int, ByteArray>>,
    val answerStores: List<BackupExtensionStore>,
    val answerSearches: List<BackupSavedSearch>,
    val answerCategories: List<BackupSourceCategory>,
    val answerFeeds: List<BackupFeed>,
    val driveChanged: Boolean,
    /** What each item looks like in the merged file, to know what a later sync has already seen. */
    val fingerprints: Map<String, String>,
)

/**
 * Merges the extension stores (the extension repositories of this server), the saved searches and the source categories
 * with the Drive file, as Komikku does: items are told apart by what identifies them, an item deleted on one device
 * is deleted on the others, and one changed here since the last sync wins over Drive's copy. Source categories carry
 * a version, so the newer one wins.
 *
 * What a device deleted since the last sync is found by what it synced before: an item it knew then and no longer has.
 */
internal class DriveOrganization(
    private val protoBuf: ProtoBuf,
    private val driveRoot: RawMessage,
    private val local: Backup,
    /** What each item looked like when this device last synced, by "kind|key". */
    private val synced: Map<String, String>,
    val enabled: Boolean,
) {
    /** The items this device had at the last sync and has no longer. */
    val deletedHere: List<BackupDeletedItem> =
        if (!enabled) {
            emptyList()
        } else {
            val present =
                buildSet {
                    local.backupExtensionStores.forEach { add(idOf(TOMBSTONE_EXTENSION_STORE, it.indexUrl)) }
                    local.backupSavedSearches.forEach { add(idOf(TOMBSTONE_SAVED_SEARCH, savedSearchKey(it))) }
                    local.backupFeeds.forEach { add(idOf(TOMBSTONE_FEED, Feeds.driveKey(it))) }
                    local.backupSourceCategories.forEach { add(idOf(TOMBSTONE_SOURCE_CATEGORY, sourceCategoryKey(it.uid))) }
                }
            synced.keys
                .filter { it !in present }
                .mapNotNull { id ->
                    val kind = id.substringBefore('|')
                    if (kind in setOf(TOMBSTONE_EXTENSION_STORE, TOMBSTONE_SAVED_SEARCH, TOMBSTONE_SOURCE_CATEGORY, TOMBSTONE_FEED)) {
                        BackupDeletedItem(kind = kind, key = id.substringAfter('|'))
                    } else {
                        null
                    }
                }
        }

    fun merge(tombstones: DriveTombstones): MergedOrganization {
        if (!enabled) return MergedOrganization(emptyList(), emptyList(), emptyList(), emptyList(), emptyList(), false, emptyMap())
        val fingerprints = LinkedHashMap<String, String>()
        var changed = false

        val stores =
            mergeKeyed(
                tombstones,
                TOMBSTONE_EXTENSION_STORE,
                FIELD_EXTENSION_STORES,
                local.backupExtensionStores,
                BackupExtensionStore.serializer(),
                { it.indexUrl },
                // a store is told apart by its address, the rest is read from the store itself
                { "1" },
            )
        val searches =
            mergeKeyed(
                tombstones,
                TOMBSTONE_SAVED_SEARCH,
                FIELD_SAVED_SEARCHES,
                local.backupSavedSearches,
                BackupSavedSearch.serializer(),
                ::savedSearchKey,
                { fingerprint(protoBuf.encodeToByteArray(BackupSavedSearch.serializer(), it)) },
            )
        val feeds =
            mergeKeyed(
                tombstones,
                TOMBSTONE_FEED,
                FIELD_FEEDS,
                local.backupFeeds,
                BackupFeed.serializer(),
                Feeds::driveKey,
                { "1" },
            )
        val categories = mergeCategories(tombstones)

        val fields = mutableListOf<Pair<Int, ByteArray>>()
        stores.bodies.forEach { fields += FIELD_EXTENSION_STORES to it }
        searches.bodies.forEach { fields += FIELD_SAVED_SEARCHES to it }
        categories.raw.forEach { fields += FIELD_SOURCE_CATEGORIES to it }
        feeds.bodies.forEach { fields += FIELD_FEEDS to it }
        fingerprints += feeds.fingerprints
        fingerprints += stores.fingerprints
        fingerprints += searches.fingerprints
        categories.values.forEach {
            fingerprints[idOf(TOMBSTONE_SOURCE_CATEGORY, sourceCategoryKey(it.uid))] = "v${it.version}"
        }
        changed = stores.changed || searches.changed || feeds.changed || categories.changed
        return MergedOrganization(fields, stores.answer, searches.answer, categories.values, feeds.answer, changed, fingerprints)
    }

    private class Keyed<T>(
        val bodies: List<ByteArray>,
        val answer: List<T>,
        val changed: Boolean,
        val fingerprints: Map<String, String>,
    )

    private fun driveBodies(number: Int): List<ByteArray> = driveRoot.messages(number)

    private fun <T> mergeKeyed(
        tombstones: DriveTombstones,
        kind: String,
        number: Int,
        mine: List<T>,
        serializer: KSerializer<T>,
        keyOf: (T) -> String,
        fingerprintOf: (T) -> String,
    ): Keyed<T> {
        val known = serializer.descriptor.fieldNumbers()
        val here = LinkedHashMap<String, T>()
        mine.forEach { here[keyOf(it)] = it }
        val result = LinkedHashMap<String, ByteArray>()
        val answer = mutableListOf<T>()
        var changed = false
        driveBodies(number).forEach { body ->
            val value = protoBuf.decodeFromByteArray(serializer, body)
            val key = keyOf(value)
            if (key in result) return@forEach
            val local = here[key]
            if (local == null && tombstones.bury(kind, key)) {
                changed = true
                return@forEach
            }
            result[key] = body
            val id = idOf(kind, key)
            when {
                local == null -> {
                    if (synced[id] != fingerprintOf(value)) answer += value
                }

                fingerprintOf(local) == fingerprintOf(value) -> {
                    Unit
                }

                synced[id] != fingerprintOf(local) -> {
                    result[key] = protoBuf.encodeToByteArray(serializer, local) + unknownFields(body, known)
                    changed = true
                }

                else -> {
                    answer += value
                }
            }
        }
        here.forEach { (key, value) ->
            if (key in result) return@forEach
            if (!tombstones.admitUnversioned(kind, key)) return@forEach
            result[key] = protoBuf.encodeToByteArray(serializer, value)
            changed = true
        }
        val fingerprints =
            result.mapKeys { idOf(kind, it.key) }.mapValues { (_, body) -> fingerprintOf(protoBuf.decodeFromByteArray(serializer, body)) }
        return Keyed(result.values.toList(), answer, changed, fingerprints)
    }

    private class MergedCategories(
        val values: List<BackupSourceCategory>,
        val raw: List<ByteArray>,
        val changed: Boolean,
    )

    private fun mergeCategories(tombstones: DriveTombstones): MergedCategories {
        var changed = false
        val values = LinkedHashMap<Long, BackupSourceCategory>()
        val unknown = HashMap<Long, ByteArray>()
        val known = BackupSourceCategory.serializer().descriptor.fieldNumbers()
        driveBodies(FIELD_SOURCE_CATEGORIES).forEach { body ->
            val category = protoBuf.decodeFromByteArray(BackupSourceCategory.serializer(), body)
            if (tombstones.bury(TOMBSTONE_SOURCE_CATEGORY, sourceCategoryKey(category.uid), category.version, category.lastModifiedAt)) {
                changed = true
                return@forEach
            }
            values[category.uid] = category
            unknown[category.uid] = unknownFields(body, known)
        }
        local.backupSourceCategories.forEach { category ->
            val theirs = values[category.uid] ?: values.values.firstOrNull { it.name.equals(category.name, ignoreCase = true) }
            if (theirs == null) {
                if (tombstones.admit(
                        TOMBSTONE_SOURCE_CATEGORY,
                        sourceCategoryKey(category.uid),
                        category.version,
                        category.lastModifiedAt,
                    )
                ) {
                    values[category.uid] = category
                    changed = true
                }
                return@forEach
            }
            val newer =
                category.version > theirs.version ||
                    (
                        category.version == theirs.version &&
                            tombstones.clamp(category.lastModifiedAt) > tombstones.clamp(theirs.lastModifiedAt)
                    )
            if (theirs.uid != category.uid) {
                // The same category made on both devices: it keeps the sources of both
                val sources = (theirs.sourceIds + category.sourceIds).distinct()
                if (newer || sources.size != theirs.sourceIds.size) {
                    values[theirs.uid] =
                        theirs.copy(
                            sourceIds = sources,
                            version = maxOf(theirs.version, category.version) + 1,
                            lastModifiedAt = maxOf(theirs.lastModifiedAt, category.lastModifiedAt),
                        )
                    changed = true
                }
            } else if (newer) {
                values[theirs.uid] = category
                changed = true
            }
        }
        var sorted = values.values.sortedBy { it.order }
        if (sorted.zipWithNext().any { (first, second) -> first.order >= second.order }) {
            sorted = sorted.mapIndexed { index, category -> category.copy(order = index.toLong()) }
            changed = true
        }
        return MergedCategories(
            sorted,
            sorted.map { protoBuf.encodeToByteArray(BackupSourceCategory.serializer(), it) + (unknown[it.uid] ?: ByteArray(0)) },
            changed,
        )
    }

    private fun fingerprint(bytes: ByteArray): String =
        MessageDigest
            .getInstance("SHA-256")
            .digest(bytes)
            .joinToString("") {
                "%02x".format(it)
            }.take(16)
}

internal fun ByteArrayOutputStream.writeFields(fields: List<Pair<Int, ByteArray>>) {
    fields.forEach { (number, body) -> writeMessage(number, body) }
}
