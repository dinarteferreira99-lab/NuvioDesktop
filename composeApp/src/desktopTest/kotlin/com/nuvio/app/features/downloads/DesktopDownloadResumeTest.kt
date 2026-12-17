package com.nuvio.app.features.downloads

import com.nuvio.app.core.storage.DesktopStorage
import com.sun.net.httpserver.HttpServer
import com.nuvio.app.features.details.MetaVideo
import com.nuvio.app.features.streams.StreamItem
import com.nuvio.app.features.streams.StreamBehaviorHints
import com.nuvio.app.features.streams.seasonEpisodes
import com.nuvio.app.features.streams.seasonMatch
import java.io.File
import java.net.InetSocketAddress
import java.net.URI
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger
import kotlin.random.Random
import kotlin.test.Test
import kotlin.test.assertContentEquals
import kotlin.test.assertEquals
import kotlin.test.assertNull
import kotlin.test.assertTrue

class DesktopDownloadResumeTest {
    @Test
    fun addonRedirectToLoginPageDoesNotCreateVideo() {
        val server = HttpServer.create(InetSocketAddress("127.0.0.1", 0), 0)
        server.createContext("/addon") { exchange ->
            exchange.responseHeaders.add("Location", "/login")
            exchange.sendResponseHeaders(302, -1)
            exchange.close()
        }
        server.createContext("/login") { exchange ->
            exchange.responseHeaders.add("Content-Type", "text/html; charset=utf-8")
            exchange.sendResponseHeaders(200, 5)
            exchange.responseBody.use { it.write("login".encodeToByteArray()) }
        }
        server.start()
        val fileName = "nuvio-addon-test-${System.nanoTime()}.mkv"
        val file = DesktopStorage.rootDir.resolve("downloads").resolve(fileName).toFile()
        val done = CountDownLatch(1)
        var failure: String? = null
        try {
            DownloadsPlatformDownloader.start(
                request = DownloadPlatformRequest(testItem("http://127.0.0.1:${server.address.port}/addon", fileName)),
                onProgress = { _, _ -> },
                onSuccess = { _, _ -> done.countDown() },
                onFailure = { failure = it; done.countDown() },
                onPaused = { done.countDown() },
            )
            assertTrue(done.await(10, TimeUnit.SECONDS))
            assertTrue(failure.orEmpty().contains("Provider returned"))
            assertTrue(!file.exists())
        } finally {
            server.stop(0)
            file.delete()
            File(file.parentFile, "$fileName.part").delete()
        }
    }

    @Test
    fun dropped_connections_resume_from_the_partial_file_instead_of_failing() {
        val payload = Random(42).nextBytes(3 * 1024 * 1024)
        val dropAfterBytes = 512 * 1024
        val droppedResponses = 2
        val requestCount = AtomicInteger(0)
        val rangeHeaders = mutableListOf<String?>()

        val server = HttpServer.create(InetSocketAddress("127.0.0.1", 0), 0)
        server.createContext("/video.mkv") { exchange ->
            val requestIndex = requestCount.getAndIncrement()
            val range = exchange.requestHeaders.getFirst("Range")
            synchronized(rangeHeaders) { rangeHeaders += range }
            val start = range?.removePrefix("bytes=")?.substringBefore('-')?.toIntOrNull() ?: 0
            val body = payload.copyOfRange(start, payload.size)
            if (start > 0) {
                exchange.responseHeaders.add("Content-Range", "bytes $start-${payload.size - 1}/${payload.size}")
            }
            exchange.sendResponseHeaders(if (start > 0) 206 else 200, body.size.toLong())
            exchange.responseBody.use { output ->
                if (requestIndex < droppedResponses) {
                    output.write(body, 0, dropAfterBytes)
                    output.flush()
                    // Close the socket mid-body, like a CDN or flaky network dropping the connection.
                    exchange.close()
                } else {
                    output.write(body)
                }
            }
        }
        server.start()

        val fileName = "nuvio-resume-test-${System.nanoTime()}.mkv"
        val downloadsDir = DesktopStorage.rootDir.resolve("downloads").toFile()
        val completed = CountDownLatch(1)
        var successUri: String? = null
        var failureMessage: String? = null

        try {
            DownloadsPlatformDownloader.start(
                request = DownloadPlatformRequest(
                    testItem(
                        sourceUrl = "http://127.0.0.1:${server.address.port}/video.mkv",
                        fileName = fileName,
                    ),
                ),
                onProgress = { _, _ -> },
                onSuccess = { uri, _ ->
                    successUri = uri
                    completed.countDown()
                },
                onFailure = { message ->
                    failureMessage = message
                    completed.countDown()
                },
                onPaused = { completed.countDown() },
            )

            assertTrue(completed.await(60, TimeUnit.SECONDS), "download did not finish")
            assertNull(failureMessage, "download failed instead of resuming")
            val downloaded = File(URI(successUri!!))
            assertContentEquals(payload, downloaded.readBytes())
            assertEquals(droppedResponses + 1, requestCount.get())
            synchronized(rangeHeaders) {
                assertNull(rangeHeaders.first())
                assertTrue(rangeHeaders.drop(1).all { it != null && it.startsWith("bytes=") && it != "bytes=0-" })
            }
        } finally {
            server.stop(0)
            File(downloadsDir, fileName).delete()
            File(downloadsDir, "$fileName.part").delete()
        }
    }

    @Test
    fun pausingReleasesAStalledResponse() {
        val headersReceived = CountDownLatch(1)
        val paused = CountDownLatch(1)
        val release = CountDownLatch(1)
        val server = HttpServer.create(InetSocketAddress("127.0.0.1", 0), 0)
        server.createContext("/video.mkv") { exchange ->
            exchange.sendResponseHeaders(200, 2)
            exchange.responseBody.write(1)
            exchange.responseBody.flush()
            release.await(15, TimeUnit.SECONDS)
            exchange.close()
        }
        server.start()

        val fileName = "pause-test-${System.nanoTime()}.mkv"
        try {
            val handle = DownloadsPlatformDownloader.start(
                request = DownloadPlatformRequest(
                    testItem("http://127.0.0.1:${server.address.port}/video.mkv", fileName),
                ),
                onProgress = { _, _ -> headersReceived.countDown() },
                onSuccess = { _, _ -> },
                onFailure = {},
                onPaused = { paused.countDown() },
            )
            assertTrue(headersReceived.await(5, TimeUnit.SECONDS))
            handle.cancel()
            assertTrue(paused.await(5, TimeUnit.SECONDS))
        } finally {
            release.countDown()
            server.stop(0)
            DownloadsPlatformDownloader.removePartialFile(fileName)
        }
    }

    @Test
    fun resumesOnlyWhenTheResponseStartsAtTheRequestedByte() {
        val payload = "complete video".encodeToByteArray()
        val rangeHeaders = mutableListOf<String?>()
        val server = HttpServer.create(InetSocketAddress("127.0.0.1", 0), 0)
        server.createContext("/video.mkv") { exchange ->
            val range = exchange.requestHeaders.getFirst("Range")
            synchronized(rangeHeaders) { rangeHeaders += range }
            if (range != null) {
                exchange.responseHeaders.add("Content-Range", "bytes 0-${payload.size - 1}/${payload.size}")
            }
            exchange.sendResponseHeaders(if (range != null) 206 else 200, payload.size.toLong())
            exchange.responseBody.use { it.write(payload) }
        }
        server.start()

        val fileName = "nuvio-range-test-${System.nanoTime()}.mkv"
        val downloadsDir = DesktopStorage.rootDir.resolve("downloads").toFile().apply { mkdirs() }
        val partial = File(downloadsDir, "$fileName.part")
        val destination = File(downloadsDir, fileName)
        val completed = CountDownLatch(1)
        var failureMessage: String? = null

        try {
            partial.writeBytes(payload.copyOfRange(0, 4))
            DownloadsPlatformDownloader.start(
                request = DownloadPlatformRequest(
                    testItem("http://127.0.0.1:${server.address.port}/video.mkv", fileName),
                ),
                onProgress = { _, _ -> },
                onSuccess = { _, _ -> completed.countDown() },
                onFailure = { message ->
                    failureMessage = message
                    completed.countDown()
                },
                onPaused = { completed.countDown() },
            )

            assertTrue(completed.await(10, TimeUnit.SECONDS), "download did not finish")
            assertNull(failureMessage)
            assertContentEquals(payload, destination.readBytes())
            synchronized(rangeHeaders) { assertEquals(listOf("bytes=4-", null), rangeHeaders) }
        } finally {
            server.stop(0)
            destination.delete()
            partial.delete()
        }
    }

    @Test
    fun completeZeroBasedPartialResponseCanSatisfyAFullRequest() =
        downloadFromZeroBasedPartialResponse(firstResponseLimit = Int.MAX_VALUE)

    @Test
    fun shortZeroBasedPartialResponseResumesAtTheNextByte() =
        downloadFromZeroBasedPartialResponse(firstResponseLimit = 4)

    private fun downloadFromZeroBasedPartialResponse(firstResponseLimit: Int) {
        val payload = "complete video".encodeToByteArray()
        val firstResponseEnd = minOf(firstResponseLimit, payload.size)
        val requestedRanges = mutableListOf<String?>()
        val server = HttpServer.create(InetSocketAddress("127.0.0.1", 0), 0)
        server.createContext("/video.mkv") { exchange ->
            val range = exchange.requestHeaders.getFirst("Range")
            synchronized(requestedRanges) { requestedRanges += range }
            val start = range?.removePrefix("bytes=")?.substringBefore('-')?.toIntOrNull() ?: 0
            val end = if (range == null) firstResponseEnd else payload.size
            val body = payload.copyOfRange(start, end)
            exchange.responseHeaders.add("Content-Range", "bytes $start-${end - 1}/${payload.size}")
            exchange.sendResponseHeaders(206, body.size.toLong())
            exchange.responseBody.use { it.write(body) }
        }
        server.start()

        val fileName = "nuvio-full-range-test-${System.nanoTime()}.mkv"
        val downloadsDir = DesktopStorage.rootDir.resolve("downloads").toFile()
        val destination = File(downloadsDir, fileName)
        val completed = CountDownLatch(1)
        var failureMessage: String? = null
        try {
            DownloadsPlatformDownloader.start(
                request = DownloadPlatformRequest(
                    testItem("http://127.0.0.1:${server.address.port}/video.mkv", fileName),
                ),
                onProgress = { _, _ -> },
                onSuccess = { _, _ -> completed.countDown() },
                onFailure = { message ->
                    failureMessage = message
                    completed.countDown()
                },
                onPaused = { completed.countDown() },
            )

            assertTrue(completed.await(10, TimeUnit.SECONDS), "download did not finish")
            assertNull(failureMessage)
            assertContentEquals(payload, destination.readBytes())
            val expectedRanges: List<String?> = if (firstResponseEnd == payload.size) {
                listOf(null)
            } else {
                listOf(null, "bytes=$firstResponseEnd-")
            }
            synchronized(requestedRanges) { assertEquals(expectedRanges, requestedRanges) }
        } finally {
            server.stop(0)
            destination.delete()
            File(downloadsDir, "$fileName.part").delete()
        }
    }

    @Test
    fun seasonSelectionUsesMatchingAddonAndQuality() {
        val first = MetaVideo("one", "First", season = 2, episode = 1)
        val second = first.copy(id = "two", episode = 2)
        val videos = listOf(second, first.copy(season = 1), first, second, first.copy(episode = 3, available = false))
        assertEquals(listOf(first, second), seasonEpisodes(videos, 2))
        val seed = StreamItem(name = "1080p", addonName = "Example", addonId = "addon:test",
            url = "https://example.org/a.mp4", behaviorHints = StreamBehaviorHints(bingeGroup = "series"))
        val match = seed.copy(url = "https://example.org/b.mp4")
        val wrong = listOf(match.copy(name = "720p"), match.copy(addonId = "other"))
        assertNull(seasonMatch(seed, wrong))
        assertEquals(match, seasonMatch(seed, wrong + match.copy(behaviorHints = StreamBehaviorHints()) + match))
    }

    @Test
    fun parallelRangesKeepExactBytes() = checkRanges(false)

    @Test
    fun ignoredRangesFallBackToFullTransfer() = checkRanges(true)

    private fun checkRanges(ignoreRanges: Boolean) {
        val bytes = Random(17).nextBytes(17 * 1024 * 1024 + 73)
        val server = HttpServer.create(InetSocketAddress("127.0.0.1", 0), 0)
        val pool = java.util.concurrent.Executors.newFixedThreadPool(6)
        server.executor = pool
        val active = AtomicInteger()
        val peak = AtomicInteger()
        val ranges = AtomicInteger()
        server.createContext("/file") { exchange ->
            val range = exchange.requestHeaders.getFirst("Range")
            exchange.responseHeaders.add("Accept-Ranges", "bytes")
            exchange.responseHeaders.add("ETag", "\"test\"")
            if (range != null) ranges.incrementAndGet()
            try {
                if (range == null || ignoreRanges) {
                    exchange.sendResponseHeaders(200, bytes.size.toLong())
                    exchange.responseBody.use { it.write(bytes) }
                } else {
                    val (from, to) = range.removePrefix("bytes=").split("-").map { it.toInt() }
                    val current = active.incrementAndGet()
                    peak.updateAndGet { maxOf(it, current) }
                    try {
                        Thread.sleep(if (from == 0) 100L else 30L)
                        exchange.responseHeaders.add("Content-Range", "bytes $from-$to/${bytes.size}")
                        exchange.sendResponseHeaders(206, (to - from + 1).toLong())
                        exchange.responseBody.use { it.write(bytes, from, to - from + 1) }
                    } finally { active.decrementAndGet() }
                }
            } finally { exchange.close() }
        }
        server.start()
        val name = "range-test-${System.nanoTime()}.mp4"
        val file = DesktopStorage.rootDir.resolve("downloads").resolve(name).toFile()
        val done = CountDownLatch(1)
        var failure: String? = null
        try {
            DownloadsPlatformDownloader.start(
                request = DownloadPlatformRequest(testItem("http://127.0.0.1:${server.address.port}/file", name)),
                onProgress = { _, _ -> },
                onSuccess = { _, _ -> done.countDown() },
                onFailure = { failure = it; done.countDown() },
                onPaused = { done.countDown() },
            )
            assertTrue(done.await(30, TimeUnit.SECONDS))
            assertNull(failure)
            assertTrue(ranges.get() > 0)
            if (!ignoreRanges) assertTrue(peak.get() in 2..4)
            assertContentEquals(bytes, file.readBytes())
        } finally {
            server.stop(0)
            pool.shutdownNow()
            file.delete()
            File(file.parentFile, "$name.part").delete()
        }
    }

    private fun testItem(sourceUrl: String, fileName: String) = DownloadItem(
        id = "resume-test",
        contentType = "movie",
        parentMetaId = "tt0000000",
        parentMetaType = "movie",
        videoId = "tt0000000",
        title = "Resume test",
        streamTitle = "Resume test",
        providerName = "test",
        sourceUrl = sourceUrl,
        fileName = fileName,
        status = DownloadStatus.Downloading,
        createdAtEpochMs = 0L,
        updatedAtEpochMs = 0L,
    )
}
