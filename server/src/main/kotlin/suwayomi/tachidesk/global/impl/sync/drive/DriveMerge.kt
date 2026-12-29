package suwayomi.tachidesk.global.impl.sync.drive

import kotlinx.serialization.protobuf.ProtoBuf
import suwayomi.tachidesk.global.impl.sync.mangaTombstoneKey
import suwayomi.tachidesk.manga.impl.backup.proto.models.Backup
import suwayomi.tachidesk.manga.impl.backup.proto.models.BackupCategory
import suwayomi.tachidesk.manga.impl.backup.proto.models.BackupChapter
import suwayomi.tachidesk.manga.impl.backup.proto.models.BackupDeletedItem
import suwayomi.tachidesk.manga.impl.backup.proto.models.BackupHistory
import suwayomi.tachidesk.manga.impl.backup.proto.models.BackupManga
import suwayomi.tachidesk.manga.impl.backup.proto.models.BackupTracking
import java.io.ByteArrayOutputStream

private const val FIELD_MANGA = 1
private const val FIELD_CATEGORIES = 2
private const val FIELD_DELETIONS = 11000

private const val MANGA_CHAPTERS = 16
private const val MANGA_CATEGORIES = 17
private const val MANGA_TRACKING = 18
private const val MANGA_FAVORITE = 100
private const val MANGA_HISTORY = 104
private const val MANGA_MODIFIED_AT = 106
private const val MANGA_VERSION = 109

private const val CHAPTER_MODIFIED_AT = 11
private const val CHAPTER_VERSION = 12

private const val KEY_SEPARATOR = '\u001f'

/** Seconds since 1970 stay below this for thousands of years, milliseconds have been above it since 1973. */
private const val FIRST_MILLISECOND_TIME = 100_000_000_000L

internal fun entryKey(manga: RawMessage): String = mangaTombstoneKey(manga.long(1), manga.string(2))

/** Written only when false. */
private fun RawMessage.isFavorite(): Boolean = !hasField(MANGA_FAVORITE) || long(MANGA_FAVORITE) != 0L

internal fun categoryKey(uid: Long): String = "uid:$uid"

/** What the user syncs. */
internal data class DriveOptions(
    val libraryEntries: Boolean = true,
    val categories: Boolean = true,
    val chapters: Boolean = true,
    val tracking: Boolean = true,
    val history: Boolean = true,
    /** The extension stores, saved searches and source categories. */
    val sourceOrganization: Boolean = true,
)

internal class DriveMergeInput(
    /** What this device holds. */
    val local: Backup,
    /** The Drive file, uncompressed; empty when Drive has none. */
    val drive: ByteArray,
    val options: DriveOptions,
    /** What was deleted here since the last sync. */
    val pending: List<BackupDeletedItem>,
    /** The upload this device last applied; a deletion made later is news to it. */
    val lastSeq: Long,
    /** The number of the upload this merge makes. */
    val seq: Long,
    /** Google's clock, in seconds. */
    val now: Long,
    /** Also sends back copies that differ at the same version, for a device whose last sync may not have finished. */
    val compareAll: Boolean = false,
    /** What each extension store, saved search and source category looked like when this device last synced. */
    val organization: Map<String, String> = emptyMap(),
)

/** What a sync changed, for the log. */
internal data class DriveMergeCounts(
    val added: Int = 0,
    val updated: Int = 0,
    val removed: Int = 0,
    val received: Int = 0,
)

internal class DriveMergeResult(
    /** The file to upload. */
    val merged: ByteArray,
    /** What this device has to apply: only the entries that differ from what it holds. */
    val answer: Backup,
    /** Whether [merged] holds anything the Drive file didn't. */
    val driveChanged: Boolean,
    val counts: DriveMergeCounts,
    /** What each extension store, saved search and source category looks like in [merged]. */
    val organization: Map<String, String> = emptyMap(),
)

/**
 * Merges this server's library into the Google Drive file with SyncYomi's rules, as Komikku does. The file is only
 * ever worked on field by field, so whatever another app wrote to it that this server doesn't know (settings,
 * saved searches, feeds, extension stores, source categories) stays in it as it was.
 */
internal class DriveMerge(
    private val input: DriveMergeInput,
    private val protoBuf: ProtoBuf,
) {
    private val options = input.options
    private val driveRoot = RawMessage(input.drive)
    private val organization = DriveOrganization(protoBuf, driveRoot, input.local, input.organization, options.sourceOrganization)
    private val tombstones =
        DriveTombstones(
            stored = driveRoot.messages(FIELD_DELETIONS).map { protoBuf.decodeFromByteArray(BackupDeletedItem.serializer(), it) },
            pending = input.pending + organization.deletedHere,
            lastSeq = input.lastSeq,
            seq = input.seq,
            now = input.now,
        )

    private var added = 0
    private var updated = 0
    private var removed = 0
    private var received = 0

    fun merge(): DriveMergeResult {
        val driveEntries = driveRoot.messages(FIELD_MANGA)
        val seen = HashSet<String>()
        val duplicated = HashSet<String>()
        driveEntries.forEach { entryKey(RawMessage(it)).let { key -> if (!seen.add(key)) duplicated += key } }

        val categories = mergeCategories()
        val organized = organization.merge(tombstones)
        val settings = DriveSettings(protoBuf, driveRoot, input.local)
        val mergedSettings = settings.merge()
        // encoded one at a time when its turn comes, so the whole library is not held a second time as bytes
        val localEntries = LinkedHashMap<String, BackupManga>()
        input.local.backupManga.forEach {
            localEntries[mangaTombstoneKey(it.source, it.url)] = it
        }

        val merged = ByteArrayOutputStream()
        val answerEntries = mutableListOf<ByteArray>()

        fun write(entry: MergedEntry) {
            val bytes = entry.bytes ?: return
            merged.writeMessage(FIELD_MANGA, bytes)
            if (entry.newHere) answerEntries += bytes
        }

        val context = EntryContext(input.compareAll, options, tombstones, categories.localOrders, categories.driveOrders)
        val groups = HashMap<String, ByteArray>()
        driveEntries.forEach {
            val key = entryKey(RawMessage(it))
            if (key in duplicated) groups[key] = groups[key]?.let { first -> joinDuplicates(key, first, it) } ?: it
        }
        val waiting = localEntries.keys.toMutableSet()
        val written = HashSet<String>()
        driveEntries.forEach { bytes ->
            val key = entryKey(RawMessage(bytes))
            if (key in duplicated && !written.add(key)) return@forEach
            waiting -= key
            write(count(mergeEntry(key, localEntries[key]?.let(::encodeManga), groups[key] ?: bytes, context)))
        }
        waiting.forEach { key -> write(count(mergeEntry(key, localEntries[key]?.let(::encodeManga), null, context))) }

        categories.raw.forEach { merged.writeMessage(FIELD_CATEGORIES, it) }
        merged.writeFields(organized.fields)
        merged.writeFields(mergedSettings.fields)
        mergedSettings.encoded.forEach { merged.write(it) }
        tombstones.remaining().forEach {
            merged.writeMessage(FIELD_DELETIONS, protoBuf.encodeToByteArray(BackupDeletedItem.serializer(), it))
        }
        // Everything this server doesn't merge goes back as it was
        val handled =
            setOf(FIELD_MANGA, FIELD_CATEGORIES, FIELD_DELETIONS) + settings.handled +
                if (organization.enabled) {
                    setOf(
                        FIELD_EXTENSION_STORES,
                        FIELD_SAVED_SEARCHES,
                        FIELD_SOURCE_CATEGORIES,
                        FIELD_FEEDS,
                    )
                } else {
                    emptySet()
                }
        driveRoot.fields.filter { it.number !in handled }.forEach {
            merged.write(driveRoot.bytes, it.start, it.end - it.start)
        }

        val answer =
            Backup(
                backupManga = answerEntries.map { protoBuf.decodeFromByteArray(BackupManga.serializer(), it) },
                backupCategories = if (options.categories) categories.values else emptyList(),
                meta = mergedSettings.answer.meta,
                userSettings = mergedSettings.answer.userSettings,
                backupPreferences = mergedSettings.answer.backupPreferences,
                backupExtensionStores = organized.answerStores,
                backupSavedSearches = organized.answerSearches,
                backupSourceCategories = organized.answerCategories,
                backupFeeds = organized.answerFeeds,
                deletions = tombstones.answer.toList(),
            )
        return DriveMergeResult(
            merged = merged.toByteArray(),
            answer = answer,
            driveChanged =
                added + updated + removed > 0 || tombstones.changed || categories.driveChanged || organized.driveChanged ||
                    mergedSettings.driveChanged ||
                    duplicated.isNotEmpty(),
            counts = DriveMergeCounts(added, updated, removed, received),
            organization = organized.fingerprints,
        )
    }

    private fun encodeManga(manga: BackupManga): ByteArray = protoBuf.encodeToByteArray(BackupManga.serializer(), manga)

    private fun count(entry: MergedEntry): MergedEntry {
        when (entry.change) {
            EntryChange.NONE -> Unit
            EntryChange.ADDED -> added++
            EntryChange.UPDATED -> updated++
            EntryChange.REMOVED -> removed++
        }
        if (entry.newHere && entry.bytes != null) received++
        return entry
    }

    /** The same entry listed twice in the file: nothing either copy holds is dropped. */
    private fun joinDuplicates(
        key: String,
        first: ByteArray,
        second: ByteArray,
    ): ByteArray =
        mergeEntry(
            key,
            local = second,
            drive = first,
            EntryContext(
                compareAll = false,
                options = DriveOptions(),
                tombstones = DriveTombstones(emptyList(), emptyList(), 0, 0, input.now),
                localOrders = null,
                driveOrders = null,
            ),
        ).bytes ?: first

    private class EntryContext(
        val compareAll: Boolean,
        val options: DriveOptions,
        val tombstones: DriveTombstones,
        /** Where the category orders an entry was written with ended up; null keeps them as they are. */
        val localOrders: Map<Long, Long>?,
        val driveOrders: Map<Long, Long>?,
    )

    private enum class EntryChange { NONE, ADDED, UPDATED, REMOVED }

    private class MergedEntry(
        val bytes: ByteArray?,
        val newHere: Boolean,
        val change: EntryChange,
    )

    private fun mergeEntry(
        key: String,
        local: ByteArray?,
        drive: ByteArray?,
        context: EntryContext,
    ): MergedEntry {
        val tombstones = context.tombstones
        var remote = drive?.let(::RawMessage)
        var mine = local?.let(::RawMessage)
        var buried = false
        if (remote != null &&
            tombstones.bury(TOMBSTONE_MANGA, key, remote.long(MANGA_VERSION), remote.long(MANGA_MODIFIED_AT))
        ) {
            remote = null
            buried = true
        }
        if (mine != null && remote == null &&
            !tombstones.admit(TOMBSTONE_MANGA, key, mine.long(MANGA_VERSION), mine.long(MANGA_MODIFIED_AT))
        ) {
            mine = null
        }
        if (mine == null && remote == null) {
            return MergedEntry(null, false, if (buried) EntryChange.REMOVED else EntryChange.NONE)
        }

        val mineVersion = mine?.long(MANGA_VERSION) ?: 0
        val mineModified = mine?.long(MANGA_MODIFIED_AT) ?: 0
        val remoteVersion = remote?.long(MANGA_VERSION) ?: 0
        val remoteModified = remote?.long(MANGA_MODIFIED_AT) ?: 0
        val mineWins =
            remote == null ||
                (mine != null && isNewer(mineVersion, mineModified, remoteVersion, remoteModified))
        val out = ByteArrayOutputStream()
        var newHere = false
        var newOnDrive = mineWins

        // The entry's own details, taken from the winner whole
        if (mineWins) {
            out.write(mine!!.only { it !in LIST_FIELDS })
            remote?.let { r -> out.write(r.only { it !in LIST_FIELDS && it !in MANGA_FIELDS }) }
        } else {
            out.write(remote!!.only { it !in LIST_FIELDS })
            newHere =
                when {
                    // A device that doesn't sync its library uploads no entry at all
                    mine == null -> {
                        context.options.libraryEntries && remote.isFavorite()
                    }

                    isNewer(remoteVersion, remoteModified, mineVersion, mineModified) -> {
                        true
                    }

                    !context.compareAll -> {
                        false
                    }

                    else -> {
                        val compared = { number: Int -> number in MANGA_FIELDS && number !in LIST_FIELDS }
                        !mine.only(compared).contentEquals(remote.only(compared))
                    }
                }
        }

        // Its categories, which belong to those details
        val mineOrders = mine?.longs(MANGA_CATEGORIES).orEmpty().mapOrders(context.localOrders)
        val remoteOrders = remote?.longs(MANGA_CATEGORIES).orEmpty().mapOrders(context.driveOrders)
        val orders = if (mineWins && context.options.categories) mineOrders else remoteOrders
        orders.forEach { out.writeLong(MANGA_CATEGORIES, it) }
        val categoriesDiffer = context.options.categories && mine != null && orders.toSet() != mineOrders.toSet()
        if (categoriesDiffer && context.compareAll) newHere = true

        val chapters = mergeChapters(key, mine, remote, context)
        val history = mergeHistory(key, mine, remote, context)
        val tracking = mergeTracking(key, mine, remote, mineWins, context)
        chapters.raw.forEach { out.writeMessage(MANGA_CHAPTERS, it) }
        history.raw.forEach { out.writeMessage(MANGA_HISTORY, it) }
        tracking.raw.forEach { out.writeMessage(MANGA_TRACKING, it) }
        if (mine != null) newHere = newHere || chapters.newHere || history.newHere || tracking.newHere
        newOnDrive = newOnDrive || chapters.newOnDrive || history.newOnDrive || tracking.newOnDrive

        val change =
            when {
                drive == null -> EntryChange.ADDED
                mineWins && remote?.isFavorite() == true && mine?.isFavorite() == false -> EntryChange.REMOVED
                newOnDrive || buried -> EntryChange.UPDATED
                else -> EntryChange.NONE
            }
        return MergedEntry(out.toByteArray(), newHere, change)
    }

    private class MergedList(
        val raw: Collection<ByteArray>,
        val newHere: Boolean,
        val newOnDrive: Boolean,
    )

    private fun mergeChapters(
        key: String,
        mine: RawMessage?,
        remote: RawMessage?,
        context: EntryContext,
    ): MergedList {
        val enabled = context.options.chapters
        val tombstones = context.tombstones
        val result = LinkedHashMap<String, ByteArray>()
        val versions = HashMap<String, Pair<Long, Long>>()
        var newOnDrive = false
        var newHere = false
        remote?.messages(MANGA_CHAPTERS).orEmpty().forEach { raw ->
            val chapter = RawMessage(raw)
            val url = chapter.string(1)
            val version = chapter.long(CHAPTER_VERSION)
            val modifiedAt = chapter.long(CHAPTER_MODIFIED_AT)
            if (enabled && tombstones.bury(TOMBSTONE_CHAPTER, "$key$KEY_SEPARATOR$url", version, modifiedAt)) {
                newOnDrive = true
                return@forEach
            }
            val listed = versions[url]
            if (listed != null && !isNewer(version, modifiedAt, listed.first, listed.second)) return@forEach
            result[url] = raw
            versions[url] = version to modifiedAt
        }
        if (enabled) {
            val driveOnly = result.keys.toMutableSet()
            mine?.messages(MANGA_CHAPTERS).orEmpty().forEach { raw ->
                val chapter = RawMessage(raw)
                val url = chapter.string(1)
                val version = chapter.long(CHAPTER_VERSION)
                val modifiedAt = chapter.long(CHAPTER_MODIFIED_AT)
                val theirs = result[url]
                driveOnly -= url
                if (theirs == null) {
                    if (tombstones.admit(TOMBSTONE_CHAPTER, "$key$KEY_SEPARATOR$url", version, modifiedAt)) {
                        result[url] = raw
                        versions[url] = version to modifiedAt
                        newOnDrive = true
                    }
                    return@forEach
                }
                val (theirVersion, theirModifiedAt) = versions.getValue(url)
                if (isNewer(version, modifiedAt, theirVersion, theirModifiedAt)) {
                    result[url] = raw + unknownFields(theirs, CHAPTER_FIELDS)
                    versions[url] = version to modifiedAt
                    newOnDrive = true
                } else if (isNewer(theirVersion, theirModifiedAt, version, modifiedAt) ||
                    (context.compareAll && !raw.contentEquals(RawMessage(theirs).only { it in CHAPTER_FIELDS }))
                ) {
                    newHere = true
                }
            }
            if (driveOnly.isNotEmpty()) newHere = true
        }
        return MergedList(result.values, newHere, newOnDrive)
    }

    private fun mergeHistory(
        key: String,
        mine: RawMessage?,
        remote: RawMessage?,
        context: EntryContext,
    ): MergedList {
        val enabled = context.options.history
        val tombstones = context.tombstones
        val result = LinkedHashMap<String, ByteArray>()
        val reads = HashMap<String, Long>()
        var newOnDrive = false
        var newHere = false
        remote?.messages(MANGA_HISTORY).orEmpty().forEach { raw ->
            val history = RawMessage(raw)
            val url = history.string(1)
            val readAt = history.long(2).toMillis()
            if (readAt <= 0) return@forEach
            if (enabled &&
                tombstones.bury(TOMBSTONE_HISTORY, "$key$KEY_SEPARATOR$url", modifiedAt = readAt / 1000)
            ) {
                newOnDrive = true
                return@forEach
            }
            if (readAt <= (reads[url] ?: 0)) return@forEach
            result[url] = raw
            reads[url] = readAt
        }
        if (enabled) {
            val driveOnly = result.keys.toMutableSet()
            mine?.messages(MANGA_HISTORY).orEmpty().forEach { raw ->
                val history = RawMessage(raw)
                val url = history.string(1)
                val readAt = history.long(2).toMillis()
                driveOnly -= url
                if (readAt <= 0) return@forEach
                val theirs = result[url]
                val theirReadAt = reads[url] ?: 0
                when {
                    theirs == null -> {
                        if (tombstones.admit(TOMBSTONE_HISTORY, "$key$KEY_SEPARATOR$url", 0, readAt / 1000)) {
                            result[url] = raw
                            reads[url] = readAt
                            newOnDrive = true
                        }
                    }

                    readAt > theirReadAt -> {
                        result[url] = raw + unknownFields(theirs, HISTORY_FIELDS)
                        reads[url] = readAt
                        newOnDrive = true
                    }

                    readAt < theirReadAt -> {
                        newHere = true
                    }
                }
            }
            // Without its chapter here there is nothing to attach a read to
            if (driveOnly.isNotEmpty() && (context.options.chapters || context.compareAll)) newHere = true
        }
        return MergedList(result.values, newHere, newOnDrive)
    }

    private fun mergeTracking(
        key: String,
        mine: RawMessage?,
        remote: RawMessage?,
        mineWins: Boolean,
        context: EntryContext,
    ): MergedList {
        val enabled = context.options.tracking
        val tombstones = context.tombstones
        val linkedHere =
            if (enabled) {
                mine?.messages(MANGA_TRACKING).orEmpty().associateBy { RawMessage(it).long(1) }
            } else {
                emptyMap()
            }
        val result = LinkedHashMap<Long, ByteArray>()
        var newOnDrive = false
        var newHere = false
        remote?.messages(MANGA_TRACKING).orEmpty().forEach { raw ->
            val tracker = RawMessage(raw).long(1)
            if (enabled && tracker !in linkedHere && tombstones.bury(TOMBSTONE_TRACKING, "$key$KEY_SEPARATOR$tracker")) {
                newOnDrive = true
            } else {
                result[tracker] = raw
            }
        }
        if (enabled && (result.keys - linkedHere.keys).isNotEmpty()) newHere = true
        linkedHere.forEach { (tracker, raw) ->
            val theirs = result[tracker]
            if (theirs == null) {
                if (tombstones.admitUnversioned(TOMBSTONE_TRACKING, "$key$KEY_SEPARATOR$tracker")) {
                    result[tracker] = raw
                    newOnDrive = true
                }
                return@forEach
            }
            if (raw.contentEquals(RawMessage(theirs).only { it in TRACKING_FIELDS })) return@forEach
            if (mineWins) {
                result[tracker] = raw + unknownFields(theirs, TRACKING_FIELDS)
                newOnDrive = true
            } else if (context.compareAll) {
                newHere = true
            }
        }
        return MergedList(result.values, newHere, newOnDrive)
    }

    private class MergedCategories(
        val values: List<BackupCategory>,
        val raw: List<ByteArray>,
        val localOrders: Map<Long, Long>,
        val driveOrders: Map<Long, Long>,
        val driveChanged: Boolean,
    )

    private class CategoryItem(
        var value: BackupCategory,
        var unknown: ByteArray,
    )

    private fun mergeCategories(): MergedCategories {
        var changed = false
        val items = mutableListOf<CategoryItem>()
        val driveByOrder = LinkedHashMap<Long, CategoryItem>()
        driveRoot.messages(FIELD_CATEGORIES).forEach { body ->
            val category = protoBuf.decodeFromByteArray(BackupCategory.serializer(), body)
            if (options.categories &&
                tombstones.bury(TOMBSTONE_CATEGORY, categoryKey(category.uid), category.version, category.lastModifiedAt)
            ) {
                changed = true
                return@forEach
            }
            val item = CategoryItem(category, unknownFields(body, CATEGORY_FIELDS))
            items += item
            driveByOrder.putIfAbsent(category.order.toLong(), item)
        }
        val localByOrder = LinkedHashMap<Long, CategoryItem>()
        if (options.categories) {
            // Parents first, so a child looks for its twin under the parent the merge settled on
            val uids = HashMap<Long, Long>()
            val local = input.local.backupCategories.map { copyOf(it) }
            local.parentsFirst().forEach { category ->
                val order = category.order.toLong()
                category.parentUid = uids[category.parentUid] ?: category.parentUid
                val uid = category.uid
                val twin =
                    items.firstOrNull { it.value.uid != 0L && it.value.uid == uid }
                        ?: items.firstOrNull { it.value.siblingNameKey() == category.siblingNameKey() }
                if (twin == null) {
                    if (tombstones.admit(TOMBSTONE_CATEGORY, categoryKey(uid), category.version, category.lastModifiedAt)) {
                        val item = CategoryItem(category, ByteArray(0))
                        items += item
                        localByOrder[order] = item
                        changed = true
                    }
                    return@forEach
                }
                localByOrder[order] = twin
                uids[uid] = twin.value.uid
                val theirs = twin.value
                if (isNewer(category.version, category.lastModifiedAt, theirs.version, theirs.lastModifiedAt)) {
                    category.uid = theirs.uid
                    twin.value = category
                    changed = true
                }
            }
        }

        // Two devices can have put different categories in the same place, and a subtree stays together
        val sorted = depthFirst(items)
        if (sorted.zipWithNext().any { (first, second) -> first.value.order >= second.value.order }) {
            sorted.forEachIndexed { index, item -> item.value.order = index }
            changed = true
        }
        return MergedCategories(
            values = sorted.map { it.value },
            raw = sorted.map { protoBuf.encodeToByteArray(BackupCategory.serializer(), it.value) + it.unknown },
            localOrders =
                localByOrder.mapValues {
                    it.value.value.order
                        .toLong()
                },
            driveOrders =
                driveByOrder.mapValues {
                    it.value.value.order
                        .toLong()
                },
            driveChanged = changed,
        )
    }

    private fun depthFirst(items: List<CategoryItem>): List<CategoryItem> {
        val uids = items.mapTo(HashSet()) { it.value.uid }
        val children =
            items.sortedBy { it.value.order }.groupBy { item ->
                item.value.parentUid.takeIf { it in uids && it != item.value.uid } ?: 0L
            }
        val result = LinkedHashSet<CategoryItem>()

        fun visit(parent: Long) {
            children[parent].orEmpty().forEach { if (result.add(it)) visit(it.value.uid) }
        }
        visit(0L)
        // Anything left names itself as its own ancestor
        items.forEach { result.add(it) }
        return result.toList()
    }

    /** Whether the first copy replaces the second: the higher version, or the later change at the same version. */
    private fun isNewer(
        version: Long,
        modifiedAt: Long,
        otherVersion: Long,
        otherModifiedAt: Long,
    ): Boolean =
        version > otherVersion ||
            (version == otherVersion && tombstones.clamp(modifiedAt) > tombstones.clamp(otherModifiedAt))

    private fun copyOf(category: BackupCategory): BackupCategory =
        protoBuf.decodeFromByteArray(BackupCategory.serializer(), protoBuf.encodeToByteArray(BackupCategory.serializer(), category))

    private companion object {
        val LIST_FIELDS = setOf(MANGA_CHAPTERS, MANGA_CATEGORIES, MANGA_TRACKING, MANGA_HISTORY)
        val MANGA_FIELDS = BackupManga.serializer().descriptor.fieldNumbers()
        val CHAPTER_FIELDS = BackupChapter.serializer().descriptor.fieldNumbers()
        val HISTORY_FIELDS = BackupHistory.serializer().descriptor.fieldNumbers()
        val TRACKING_FIELDS = BackupTracking.serializer().descriptor.fieldNumbers()
        val CATEGORY_FIELDS = BackupCategory.serializer().descriptor.fieldNumbers()
    }
}

private fun BackupCategory.siblingNameKey(): String = "$parentUid$KEY_SEPARATOR${name.trim().lowercase()}"

private fun List<Long>.mapOrders(orders: Map<Long, Long>?): List<Long> = if (orders == null) this else mapNotNull { orders[it] }.distinct()

private fun List<BackupCategory>.parentsFirst(): List<BackupCategory> {
    val byUid = associateBy { it.uid }

    fun depth(category: BackupCategory): Int {
        var depth = 0
        var parent = byUid[category.parentUid]
        while (parent != null && depth <= size) {
            depth++
            parent = byUid[parent.parentUid]
        }
        return depth
    }
    return sortedBy(::depth)
}

private fun Long.toMillis(): Long = if (this in 1 until FIRST_MILLISECOND_TIME) this * 1000 else this
