package suwayomi.tachidesk.global.impl.sync.drive

import kotlinx.serialization.protobuf.ProtoBuf
import suwayomi.tachidesk.global.impl.sync.chapterTombstoneKey
import suwayomi.tachidesk.global.impl.sync.mangaTombstoneKey
import suwayomi.tachidesk.manga.impl.backup.proto.models.Backup
import suwayomi.tachidesk.manga.impl.backup.proto.models.BackupChapter
import suwayomi.tachidesk.manga.impl.backup.proto.models.BackupDeletedItem
import suwayomi.tachidesk.manga.impl.backup.proto.models.BackupManga
import java.io.ByteArrayInputStream
import java.io.ByteArrayOutputStream
import java.security.MessageDigest
import java.util.zip.GZIPInputStream
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertNull
import kotlin.test.assertTrue

internal class FakeStorage : DriveStorage {
    var clock = 1_000_000L
    override val now: Long get() = clock
    val files = LinkedHashMap<String, Pair<DriveFile, ByteArray>>()
    private var counter = 0
    var visible = mutableListOf<String>()
    var uploads = 0

    override fun list(): List<DriveFile> = files.values.map { it.first }

    override fun download(id: String): ByteArray = files.getValue(id).second

    override fun upload(
        id: String?,
        name: String,
        content: ByteArray,
        properties: Map<String, String>,
    ): DriveFile {
        uploads++
        val key = id ?: "f${counter++}"
        val created = files[key]?.first?.createdAt ?: (clock * 1000 + counter)
        val file = DriveFile(key, name, created, clock * 1000, content.size.toLong(), md5(content), properties)
        files[key] = file to content
        return file
    }

    override fun copy(
        id: String,
        name: String,
        properties: Map<String, String>,
    ) {
        val (_, content) = files.getValue(id)
        val key = "f${counter++}"
        files[key] = DriveFile(key, name, clock * 1000 + counter, clock * 1000, content.size.toLong(), md5(content), properties) to content
    }

    override fun delete(id: String) {
        files.remove(id)
    }

    override fun saveVisible(
        folder: String,
        name: String,
        content: ByteArray,
        keep: (List<String>) -> Set<String>,
        isOurs: (String) -> Boolean,
    ) {
        visible += name
    }

    private fun md5(bytes: ByteArray) = MessageDigest.getInstance("MD5").digest(bytes).joinToString("") { "%02x".format(it) }
}

class DriveSyncTest {
    private val protoBuf = ProtoBuf

    private fun manga(
        url: String,
        version: Long = 1,
        modifiedAt: Long = 100,
        title: String = url,
        chapters: List<BackupChapter> = emptyList(),
    ) = BackupManga(source = 1, url = url, title = title, version = version, lastModifiedAt = modifiedAt, chapters = chapters)

    private fun chapter(
        url: String,
        version: Long = 1,
        modifiedAt: Long = 100,
        read: Boolean = false,
    ) = BackupChapter(url = url, name = url, read = read, version = version, lastModifiedAt = modifiedAt)

    private fun sync(
        storage: FakeStorage,
        local: Backup,
        pending: List<BackupDeletedItem> = emptyList(),
        lastSeq: Long = 0,
        generation: String = "",
        compareAll: Boolean = false,
        before: () -> Unit = {},
    ): DriveSyncResult =
        DriveSync(DriveVault(storage, "Komikku_sync.proto.gz"), protoBuf, beforeUpload = before).run(
            DriveSyncRequest(local, DriveOptions(), pending, lastSeq, compareAll, "device", generation),
        )

    private fun library(storage: FakeStorage): Backup {
        val file = DriveVault(storage, "Komikku_sync.proto.gz").main()!!
        return protoBuf.decodeFromByteArray(Backup.serializer(), DriveVault(storage, "Komikku_sync.proto.gz").download(file))
    }

    @Test
    fun `the first sync uploads the library compressed`() {
        val storage = FakeStorage()
        val result = sync(storage, Backup(backupManga = listOf(manga("a"))))
        assertEquals(1, result.seq)
        val stored =
            storage.files.values
                .single()
                .second
        val plain = GZIPInputStream(ByteArrayInputStream(stored)).readBytes()
        assertEquals(listOf("a"), protoBuf.decodeFromByteArray(Backup.serializer(), plain).backupManga.map { it.url })
    }

    @Test
    fun `the newer version of a manga wins and the other device receives it`() {
        val storage = FakeStorage()
        sync(storage, Backup(backupManga = listOf(manga("a", version = 1, title = "old"))))
        val second = sync(storage, Backup(backupManga = listOf(manga("a", version = 3, title = "new"))), lastSeq = 1)
        assertTrue(second.answer.backupManga.isEmpty(), "this device already holds the newest")
        assertEquals("new", library(storage).backupManga.single().title)

        val other = sync(storage, Backup(backupManga = listOf(manga("a", version = 1, title = "old"))), lastSeq = 1)
        assertEquals(
            "new",
            other.answer.backupManga
                .single()
                .title,
        )
        assertEquals("new", library(storage).backupManga.single().title)
    }

    @Test
    fun `a manga only the other device has is received`() {
        val storage = FakeStorage()
        sync(storage, Backup(backupManga = listOf(manga("a"), manga("b"))))
        val result = sync(storage, Backup(backupManga = listOf(manga("a"))))
        assertEquals(listOf("b"), result.answer.backupManga.map { it.url })
        assertEquals(setOf("a", "b"), library(storage).backupManga.map { it.url }.toSet())
    }

    @Test
    fun `a deleted chapter stays deleted until a newer change`() {
        val storage = FakeStorage()
        val both = manga("a", chapters = listOf(chapter("c1"), chapter("c2")))
        sync(storage, Backup(backupManga = listOf(both)))
        val key = chapterTombstoneKey(1, "a", "c2")
        // this device deleted c2
        sync(
            storage,
            Backup(backupManga = listOf(manga("a", chapters = listOf(chapter("c1"))))),
            pending = listOf(BackupDeletedItem(kind = "chapter", key = key)),
            lastSeq = 1,
        )
        assertEquals(
            listOf("c1"),
            library(storage)
                .backupManga
                .single()
                .chapters
                .map { it.url },
        )

        // an older copy on another device can't bring it back, and is told to delete it
        val other = sync(storage, Backup(backupManga = listOf(both)), lastSeq = 1)
        assertEquals(
            listOf("c1"),
            library(storage)
                .backupManga
                .single()
                .chapters
                .map { it.url },
        )
        assertTrue(other.answer.deletions.any { it.kind == "chapter" && it.key == key })

        // a newer change to it does
        val back = manga("a", chapters = listOf(chapter("c1"), chapter("c2", version = 5, modifiedAt = 999_999)))
        sync(storage, Backup(backupManga = listOf(back)), lastSeq = 2)
        assertEquals(
            setOf("c1", "c2"),
            library(storage)
                .backupManga
                .single()
                .chapters
                .map { it.url }
                .toSet(),
        )
    }

    @Test
    fun `a manga deleted here is not brought back by an older copy`() {
        val storage = FakeStorage()
        sync(storage, Backup(backupManga = listOf(manga("a"), manga("b"))))
        sync(
            storage,
            Backup(backupManga = listOf(manga("a"))),
            pending = listOf(BackupDeletedItem(kind = "manga", key = mangaTombstoneKey(1, "b"))),
            lastSeq = 1,
        )
        assertEquals(listOf("a"), library(storage).backupManga.map { it.url })
        sync(storage, Backup(backupManga = listOf(manga("a"), manga("b"))), lastSeq = 1)
        assertEquals(listOf("a"), library(storage).backupManga.map { it.url })
    }

    @Test
    fun `a clock set ahead can't win by lying about the time`() {
        val storage = FakeStorage()
        sync(storage, Backup(backupManga = listOf(manga("a", modifiedAt = 100, title = "first"))))
        // one device with its clock a year ahead, then another one even further ahead, both at the same version
        sync(storage, Backup(backupManga = listOf(manga("a", modifiedAt = 1_000_000 + 31_536_000, title = "ahead"))), lastSeq = 1)
        assertEquals("ahead", library(storage).backupManga.single().title)
        sync(storage, Backup(backupManga = listOf(manga("a", modifiedAt = 1_000_000 + 63_072_000, title = "further"))), lastSeq = 2)
        assertEquals("ahead", library(storage).backupManga.single().title)
        // a higher version still wins
        sync(storage, Backup(backupManga = listOf(manga("a", version = 2, modifiedAt = 1_000_000, title = "real"))), lastSeq = 3)
        assertEquals("real", library(storage).backupManga.single().title)
    }

    @Test
    fun `what another app wrote that this server doesn't know is kept`() {
        val storage = FakeStorage()
        sync(storage, Backup(backupManga = listOf(manga("a"))))
        val vault = DriveVault(storage, "Komikku_sync.proto.gz")
        val file = vault.main()!!
        // another app's settings (field 104) and a field nobody here knows (field 777)
        val extra = ByteArrayOutputStream()
        extra.write(vault.download(file))
        extra.writeMessage(104, byteArrayOf(10, 3, 'k'.code.toByte(), 'e'.code.toByte(), 'y'.code.toByte()))
        extra.writeMessage(777, byteArrayOf(1, 2, 3))
        storage.upload(file.id, file.name, gzip(extra.toByteArray()), file.properties)

        sync(storage, Backup(backupManga = listOf(manga("a", version = 2))), lastSeq = 1)
        val after = RawMessage(vault.download(vault.main()!!))
        assertEquals(1, after.messages(104).size)
        assertEquals(1, after.messages(777).size)
        assertTrue(after.messages(777).single().contentEquals(byteArrayOf(1, 2, 3)))
    }

    @Test
    fun `a damaged file is neither merged nor written over`() {
        val storage = FakeStorage()
        storage.upload(null, "Komikku_sync.proto.gz", byteArrayOf(1, 2, 3, 4), mapOf("seq" to "5"))
        val before =
            storage.files.values
                .single()
                .second
                .copyOf()
        assertFailsWith<DriveDamagedException> { sync(storage, Backup(backupManga = listOf(manga("a")))) }
        assertTrue(
            storage.files.values
                .single()
                .second
                .contentEquals(before),
        )
        assertEquals(1, storage.uploads)
    }

    @Test
    fun `a truncated library is refused`() {
        val storage = FakeStorage()
        // a length that runs past the end of the data
        storage.upload(null, "Komikku_sync.proto.gz", gzip(byteArrayOf(0x0a, 0x7f, 1)), mapOf("seq" to "1"))
        assertFailsWith<DriveDamagedException> { sync(storage, Backup(backupManga = listOf(manga("a")))) }
    }

    @Test
    fun `a restored older copy has to be agreed to first`() {
        val storage = FakeStorage()
        sync(storage, Backup(backupManga = listOf(manga("a"))))
        val file = DriveVault(storage, "Komikku_sync.proto.gz").main()!!
        storage.files[file.id] =
            file.let { DriveFile(it.id, it.name, it.createdAt, it.modifiedAt, it.size, it.md5, it.properties + ("generation" to "g2")) } to
            storage.files.getValue(file.id).second
        assertFailsWith<DriveBusyException> { sync(storage, Backup(backupManga = listOf(manga("a"))), lastSeq = 1) }
        // once this device is level with it the sync goes through
        sync(storage, Backup(backupManga = listOf(manga("a"))), lastSeq = 1, generation = "g2")
    }

    @Test
    fun `older copies are kept before the file is written over, at most ten`() {
        val storage = FakeStorage()
        sync(storage, Backup(backupManga = listOf(manga("a"))))
        repeat(15) { index ->
            storage.clock += 20 * 60
            sync(storage, Backup(backupManga = listOf(manga("a", version = index + 2L))), lastSeq = (index + 1).toLong())
        }
        assertEquals(10, storage.files.values.count { it.first.name.startsWith("sync_copy_") })
    }

    @Test
    fun `syncs close together share one copy`() {
        val storage = FakeStorage()
        sync(storage, Backup(backupManga = listOf(manga("a"))))
        repeat(5) { index ->
            storage.clock += 10
            sync(storage, Backup(backupManga = listOf(manga("a", version = index + 2L))), lastSeq = (index + 1).toLong())
        }
        assertEquals(1, storage.files.values.count { it.first.name.startsWith("sync_copy_") })
    }

    @Test
    fun `nothing is written when nothing changed`() {
        val storage = FakeStorage()
        val local = Backup(backupManga = listOf(manga("a")))
        sync(storage, local)
        val uploads = storage.uploads
        var announced = false
        sync(storage, local, lastSeq = 1, before = { announced = true })
        assertEquals(uploads, storage.uploads)
        assertTrue(!announced)
    }

    @Test
    fun `an empty library is not uploaded`() {
        val storage = FakeStorage()
        assertFailsWith<IllegalStateException> {
            DriveVault(storage, "Komikku_sync.proto.gz").upload(null, ByteArray(0), 1, "", "device")
        }
        assertNull(DriveVault(storage, "Komikku_sync.proto.gz").main())
    }

    private fun gzip(bytes: ByteArray): ByteArray =
        ByteArrayOutputStream()
            .also { out ->
                java.util.zip
                    .GZIPOutputStream(out)
                    .use { it.write(bytes) }
            }.toByteArray()
}
