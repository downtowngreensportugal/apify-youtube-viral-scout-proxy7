const { Actor, log, sleep } = require('apify');
const { ApifyClient } = require('apify-client');

function parseDateAny(x) {
  if (!x) return null;
  if (typeof x === 'number') return new Date(x);
  const d = new Date(x);
  return isNaN(d.getTime()) ? null : d;
}
function hoursSince(date) {
  const now = Date.now();
  return Math.max(1, (now - date.getTime()) / 36e5);
}
function normalize(item) {
  const url = item.url || item.videoUrl || (item.id ? `https://www.youtube.com/watch?v=${item.id}` : '');
  const title = item.title || item.videoTitle || '';
  const channel = item.channel || item.channelName || item.author || '';
  const views = Number(item.viewCount || item.views || 0) || 0;
  const likes = Number(item.likeCount || item.likes || 0) || 0;
  const comments = Number(item.commentCount || item.comments || 0) || 0;
  const publishedRaw = item.publishedAt || item.uploadDate || item.time || item.date || item.publishedAtText;
  const publishedAt = parseDateAny(publishedRaw) || new Date();
  return { url, title, channel, views, likes, comments, publishedAt: publishedAt.toISOString(), _ageH: hoursSince(publishedAt), raw: item };
}

async function pollRunUntilDone(client, runId, pollSeconds=5, timeoutSeconds=180) {
  const start = Date.now();
  while (true) {
    const run = await client.run(runId).get();
    const status = run?.status || run?.data?.status;
    log.info(`Run status: ${status}`);
    if (status === 'SUCCEEDED' || status === 'FINISHED' || status === 'SUCCEED') return run;
    if (status === 'FAILED' || status === 'ABORTED' || status === 'TIMED-OUT') {
      throw new Error(`Upstream run ended with status: ${status}`);
    }
    if (((Date.now() - start)/1000) > timeoutSeconds) {
      throw new Error(`Polling timed out after ${timeoutSeconds}s`);
    }
    await sleep(pollSeconds * 1000);
  }
}

Actor.main(async () => {
  try {
    const input = await Actor.getInput() || {};
    const {
      apifyToken,
      forwardInput = {"searchQuery":"microgreens","maxResults":25},
      lastHours = 24,
      topN = 5,
      minViews = 0,
      scoreWeights = { views: 0.6, likes: 0.25, comments: 0.15 },
      maxDatasetItems = 1000,
      pollSeconds = 5,
      pollTimeoutSeconds = 180,
    } = input;

    const token = apifyToken || process.env.APIFY_TOKEN;
    if (!token) throw new Error('APIFY token ausente. Defina APIFY_TOKEN (Settings → Secrets) ou passe "apifyToken" no input.');
    const client = new ApifyClient({ token });

    // Actor IDs a tentar por ordem
    const CANDIDATES = [
      'streamers/youtube-scraper',          // principal
      'streamers/youtube-videos-scraper',   // alternativa possível
      'runtime/youtube-channel-scraper',    // fallback
    ];

    let run = null, lastErr = null, usedId = null;
    for (const id of CANDIDATES) {
      try {
        log.info(`A tentar lançar actor: ${id}`);
        run = await client.actor(id).start(forwardInput);
        usedId = id;
        break;
      } catch (e) {
        lastErr = e;
        log.warning(`Falhou ${id}: ${e?.message}`);
      }
    }
    if (!run) throw new Error(`Nenhum actor YouTube disponível. Último erro: ${lastErr?.message}`);
    log.info(`Actor iniciado: ${usedId}`);

    const runId = run?.id || run?.data?.id;
    if (!runId) throw new Error('Não foi possível obter o runId (start).');
    const finished = await pollRunUntilDone(client, runId, pollSeconds, pollTimeoutSeconds);

    const datasetId = finished?.defaultDatasetId || finished?.data?.defaultDatasetId;
    if (!datasetId) throw new Error('Não foi possível obter defaultDatasetId da run finalizada.');

    log.info('A obter itens do dataset...', { datasetId });
    const { items } = await client.dataset(datasetId).listItems({ clean: true, limit: maxDatasetItems });
    log.info(`Itens recebidos: ${items?.length || 0}`);

    const filtered = (items || []).map(normalize)
      .filter(i => i.views >= minViews)
      .filter(i => i._ageH <= lastHours)
      .map(i => {
        const score = (i.views / i._ageH) * scoreWeights.views
          + (i.likes / i._ageH) * scoreWeights.likes
          + (i.comments / i._ageH) * scoreWeights.comments;
        return { ...i, score };
      })
      .sort((a,b) => b.score - a.score)
      .slice(0, topN);

    for (const it of filtered) {
      await Actor.pushData({
        run_date: new Date().toISOString(),
        url: it.url,
        title: it.title,
        channel: it.channel,
        views: it.views,
        likes: it.likes,
        comments: it.comments,
        publishedAt: it.publishedAt,
        score: it.score,
      });
    }

    await Actor.setValue('OUTPUT', { ok: true, count: filtered.length, topN, lastHours, items: filtered });
    log.info('Concluído com sucesso.');
  } catch (err) {
    log.error(`Erro não tratado: ${err?.message}`);
    await Actor.setValue('OUTPUT', {
      ok: false,
      error: String(err?.message || err),
      stack: String(err?.stack || ''),
      hint: 'Verifica APIFY_TOKEN, actor IDs disponíveis (Store), e o input forwardInput.'
    });
    throw err;
  }
});
