package com.nuvio.app.features.streams

import androidx.compose.material3.*
import androidx.compose.runtime.*
import com.nuvio.app.core.ui.NuvioToastController
import com.nuvio.app.features.addons.AddonRepository
import com.nuvio.app.features.addons.enabledAddons
import com.nuvio.app.features.debrid.DirectDebridPlayableResult
import com.nuvio.app.features.debrid.DirectDebridPlaybackResolver
import com.nuvio.app.features.details.MetaDetailsRepository
import com.nuvio.app.features.details.MetaVideo
import com.nuvio.app.features.downloads.*
import com.nuvio.app.features.profiles.ProfileRepository
import kotlinx.coroutines.*
import kotlinx.coroutines.flow.first

internal data class SeasonRequest(
    val type: String, val parent: String, val parentType: String, val title: String,
    val logo: String?, val poster: String?, val background: String?, val season: Int,
    val videoId: String, val episode: Int,
)

internal val LocalSeasonRequest = staticCompositionLocalOf<SeasonRequest?> { null }

internal fun seasonEpisodes(videos: List<MetaVideo>, season: Int) = videos
    .filter { it.season == season && it.episode != null && it.available && it.id.isNotBlank() }
    .sortedBy { it.episode }.distinctBy { it.episode }.distinctBy { it.id }

private fun StreamItem.resolutionTag(): String? {
    val label = listOfNotNull(name, behaviorHints.filename, title, description).joinToString(" ")
    val value = Regex("""(?i)(?<![0-9])(2160|1080|720|480|4k|8k)(?:p|i)?(?![0-9])""")
        .find(label)?.groupValues?.get(1)?.lowercase()
    return if (value == "4k") "2160" else value
}

internal fun seasonMatch(seed: StreamItem, streams: List<StreamItem>): StreamItem? {
    val resolution = seed.resolutionTag()
    val group = seed.behaviorHints.bingeGroup?.takeIf { it.isNotBlank() }
    return streams.asSequence().filter {
        it.addonId == seed.addonId && it.behaviorHints.clearKeys == null &&
            (seed.sourceName.isNullOrBlank() || it.sourceName == seed.sourceName) &&
            (resolution == null || it.resolutionTag() == resolution) &&
            (it.playableDirectUrl?.isSupportedDownloadUrl() == true ||
                DirectDebridPlaybackResolver.shouldResolveToPlayableStream(it))
    }.maxByOrNull {
        (if (group != null && it.behaviorHints.bingeGroup == group) 4 else 0) +
            (if (it.name == seed.name) 2 else 0) + (if (it.playableDirectUrl != null) 1 else 0)
    }
}

private fun StreamItem.target(): InstalledStreamAddonTarget? =
    AddonRepository.uiState.value.addons.enabledAddons().firstNotNullOfOrNull { addon ->
        val manifest = addon.manifest ?: return@firstNotNullOfOrNull null
        if (addon.streamAddonInstanceId(manifest.id) != addonId) null
        else InstalledStreamAddonTarget(addonName, addonId, manifest, addon.manifestUrl)
    }

private fun SeasonRequest.exists(video: MetaVideo) = DownloadsRepository.uiState.value.items.any {
    it.parentMetaId.trim() == parent.trim() && it.seasonNumber == season && it.episodeNumber == video.episode
}

private suspend fun SeasonRequest.resolve(video: MetaVideo, seed: StreamItem, profile: Int): StreamItem? {
    val target = seed.target() ?: return null
    val selected = if (video.episode == episode && video.id == videoId) seed else {
        val targets = StreamSearchTargets(type, video.id, season, video.episode,
            listOf(target), emptyList(), emptyList())
        val result = StreamSearchSessions.search(profile, targets, forceRefresh = true)
            .first { it is StreamLoadCompletion.Addon } as StreamLoadCompletion.Addon
        seasonMatch(seed, result.group.streams) ?: return null
    }
    if (!DirectDebridPlaybackResolver.shouldResolveToPlayableStream(selected)) return selected
    val result = DirectDebridPlaybackResolver.resolveToPlayableStream(selected, season, video.episode)
    return (result as? DirectDebridPlayableResult.Success)?.stream
}

// Keep looking up fresh addon URLs as transfer slots open, even after leaving Streams.
private object SeasonQueue {
    val scope = CoroutineScope(SupervisorJob() + Dispatchers.Main)
    var job by mutableStateOf<Job?>(null)
    var progress by mutableStateOf("")
    fun start(request: SeasonRequest, seed: StreamItem, videos: List<MetaVideo>, profile: Int) {
        if (job != null || profile != ProfileRepository.activeProfileId) return
        progress = request.title
        job = scope.launch(start = CoroutineStart.LAZY) {
            var started = 0
            var skipped = 0
            try {
                for ((index, video) in videos.withIndex()) {
                    if (profile != ProfileRepository.activeProfileId) break
                    if (request.exists(video)) { skipped++; continue }
                    progress = "${request.title} · S${request.season} E${video.episode} · ${index + 1}/${videos.size}"
                    DownloadsRepository.uiState.first { state ->
                        state.items.count { it.status == DownloadStatus.Downloading } < 2
                    }
                    if (profile != ProfileRepository.activeProfileId) break
                    val stream = runCatchingUnlessCancelled {
                        withTimeoutOrNull(60_000) { request.resolve(video, seed, profile) }
                    }.getOrNull() ?: continue
                    if (profile != ProfileRepository.activeProfileId) break
                    if (request.exists(video)) { skipped++; continue }
                    val result = with(request) {
                        DownloadsRepository.enqueueFromStream(type, video.id, parent, parentType, title,
                            logo, poster, background, season, video.episode, video.title, video.thumbnail, stream)
                    }
                    if (result == DownloadEnqueueResult.Started) started++
                }
                if (profile == ProfileRepository.activeProfileId)
                    NuvioToastController.show("Season ${request.season}: $started started, $skipped existing, ${videos.size - started - skipped} unavailable")
            } catch (e: CancellationException) {
                throw e
            } catch (_: Exception) {
                NuvioToastController.show("Season queue stopped. Check Library → Downloads.")
            } finally {
                job = null
            }
        }
        job?.start()
    }
}

@Composable
internal fun SeasonButton(stream: StreamItem) {
    val request = LocalSeasonRequest.current ?: return
    if (!stream.isInstalledAddonStream || stream.target() == null) return
    var open by remember(request, stream) { mutableStateOf(false) }
    val busy = SeasonQueue.job != null
    TextButton(onClick = { open = true }) { Text(if (busy) "Queue" else "Season ↓") }
    if (!open) return
    val profile = remember { ProfileRepository.activeProfileId }
    var videos by remember { mutableStateOf<List<MetaVideo>?>(null) }
    LaunchedEffect(request, busy) {
        if (!busy) {
            DownloadsRepository.ensureLoaded()
            videos = runCatchingUnlessCancelled {
                val meta = MetaDetailsRepository.peek(request.parentType, request.parent)
                    ?: MetaDetailsRepository.fetch(request.parentType, request.parent)
                seasonEpisodes(meta?.videos.orEmpty(), request.season)
            }.getOrNull().orEmpty()
        }
    }
    val count = videos?.count { !request.exists(it) }
    AlertDialog(
        onDismissRequest = { open = false },
        title = { Text(if (busy) "Season queue" else "Download season ${request.season}?") },
        text = { Text(when {
            busy -> "${SeasonQueue.progress}\n\nStopping leaves current downloads in Library → Downloads."
            count == null -> "Looking up episodes…"
            count == 0 -> "No new episodes available. Check Library → Downloads."
            else -> "${request.title} · $count episodes via ${stream.addonName}\n\nUses the selected resolution when identified. Existing downloads are skipped. Keep Nuvio open. Track progress in Library → Downloads."
        }) },
        confirmButton = {
            TextButton(enabled = busy || (count ?: 0) > 0, onClick = {
                if (busy) SeasonQueue.job?.cancel()
                else SeasonQueue.start(request, stream, videos.orEmpty(), profile)
                open = false
            }) { Text(if (busy) "Stop queue" else "Download") }
        },
        dismissButton = { TextButton(onClick = { open = false }) { Text(if (busy) "Close" else "Cancel") } },
    )
}
