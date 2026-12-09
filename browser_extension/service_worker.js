import { buildCurl, classifyUrl } from "./capture.js";
import { shouldAutoAttach } from "./auto_listen.js";
import { createSingleFlight } from "./single_flight.js";

const API = "http://127.0.0.1:18765/capture";
const pending = new Map();
const inventoryOrigin = "https://bscm.jinritemai.com";
const attachedTabs = new Set();

async function isPaused(tabId) {
  const { pausedTabIds = [] } = await chrome.storage.session.get("pausedTabIds");
  return pausedTabIds.includes(tabId);
}

async function setPaused(tabId, paused) {
  const { pausedTabIds = [] } = await chrome.storage.session.get("pausedTabIds");
  const next = new Set(pausedTabIds);
  if (paused) next.add(tabId); else next.delete(tabId);
  await chrome.storage.session.set({ pausedTabIds: [...next] });
}

async function setStatus(tabId, text, color) {
  await chrome.action.setBadgeText({ tabId, text });
  await chrome.action.setBadgeBackgroundColor({ tabId, color });
  const status = { lastStatus: text, lastUpdated: new Date().toLocaleString() };
  if (text !== "!") status.lastError = null;
  await chrome.storage.local.set(status);
}

async function attach(tabId) {
  if (await isAttached(tabId)) return;
  await chrome.debugger.attach({ tabId }, "1.3");
  await chrome.debugger.sendCommand({ tabId }, "Network.enable");
  attachedTabs.add(tabId);
  await setStatus(tabId, "ON", "#1677ff");
}

const attachOnce = createSingleFlight(attach);

async function isAttached(tabId) {
  if (attachedTabs.has(tabId)) return true;
  const targets = await chrome.debugger.getTargets();
  const attached = targets.some(target => target.tabId === tabId && target.attached);
  if (attached) attachedTabs.add(tabId);
  return attached;
}

async function detach(tabId) {
  if (!attachedTabs.has(tabId)) return;
  await chrome.debugger.detach({ tabId });
  attachedTabs.delete(tabId);
  await setStatus(tabId, "", "#999999");
}

async function reconcileListening() {
  const [activeTab] = await chrome.tabs.query({ active: true, lastFocusedWindow: true });
  const shouldListen = activeTab?.id
    && shouldAutoAttach(activeTab.url || "", await isPaused(activeTab.id), true);
  const activeTabId = shouldListen ? activeTab.id : null;

  await Promise.all(
    [...attachedTabs]
      .filter(tabId => tabId !== activeTabId)
      .map(detach)
  );

  if (!activeTabId) return;
  try {
    await attachOnce(activeTabId);
  } catch (error) {
    await chrome.storage.local.set({ lastError: error.message, lastUpdated: new Date().toLocaleString() });
    await setStatus(activeTabId, "!", "#dc2626");
  }
}

let reconcileQueue = Promise.resolve();
function scheduleReconcile() {
  reconcileQueue = reconcileQueue.then(reconcileListening, reconcileListening);
  return reconcileQueue;
}

chrome.runtime.onMessage.addListener((message, sender, sendResponse) => {
  (async () => {
    if (["stockAnalysisClaim", "stockAnalysisExporting", "stockAnalysisFailed"].includes(message.action)) {
      if (sender.frameId !== 0 || !sender.tab?.id
          || sender.url?.split("?")[0] !== inventoryOrigin + "/views/micro/supplier/stock-analysis") {
        sendResponse({ ok: false });
        return;
      }
      const { stockAnalysis } = await chrome.storage.local.get("stockAnalysis");
      if (message.action === "stockAnalysisClaim") {
        const run = stockAnalysis?.end !== message.end || stockAnalysis.state === "failed"
          || (stockAnalysis.state !== "complete" && Date.now() - stockAnalysis.started > 180000);
        if (run) {
          await chrome.storage.local.set({ stockAnalysis: {
            end: message.end, tabId: sender.tab.id, started: Date.now(), state: "preparing"
          } });
        }
        sendResponse({ ok: true, run });
        return;
      }
      if (!stockAnalysis || stockAnalysis.tabId !== sender.tab.id || stockAnalysis.end !== message.end) {
        sendResponse({ ok: false });
        return;
      }
      stockAnalysis.state = message.action === "stockAnalysisExporting" ? "exporting" : "failed";
      await chrome.storage.local.set({ stockAnalysis });
      if (stockAnalysis.state === "failed") await setStatus(sender.tab.id, message.error, "#b91c1c");
      sendResponse({ ok: true });
      return;
    }
    const [tab] = await chrome.tabs.query({ active: true, currentWindow: true });
    if (!tab?.id) throw new Error("没有活动标签页");
    if (message.action === "toggle") {
      if (await isAttached(tab.id)) {
        await setPaused(tab.id, true);
        await detach(tab.id);
      } else {
        await setPaused(tab.id, false);
        await attachOnce(tab.id);
      }
    }
    sendResponse({ ok: true, listening: await isAttached(tab.id) });
  })().catch(error => sendResponse({ ok: false, error: error.message }));
  return true;
});

chrome.downloads.onChanged.addListener(async ({ id, state }) => {
  if (state?.current !== "complete") return;
  const { stockAnalysis } = await chrome.storage.local.get("stockAnalysis");
  if (stockAnalysis?.state !== "exporting") return;
  const [download] = await chrome.downloads.search({ id });
  if (!download || new Date(download.startTime).getTime() < stockAnalysis.started
      || !/库存概况-货品库存详情导出_.*\.xlsx$/i.test(download.filename)) return;
  try {
    const response = await fetch("http://127.0.0.1:18765/capture/stock-analysis", {
      method: "POST", headers: { "content-type": "application/json" },
      body: JSON.stringify({ file: download.filename, end: stockAnalysis.end })
    });
    if (!response.ok) throw new Error("库存报表未通过校验或交接失败");
    stockAnalysis.state = "complete";
    await setStatus(stockAnalysis.tabId, "库存报表已交付", "#15803d");
  } catch (error) {
    stockAnalysis.state = "failed";
    await setStatus(stockAnalysis.tabId, error.message, "#b91c1c");
  }
  await chrome.storage.local.set({ stockAnalysis });
});

chrome.debugger.onDetach.addListener(({ tabId }) => {
  attachedTabs.delete(tabId);
  chrome.action.setBadgeText({ tabId, text: "" });
});

chrome.tabs.onActivated.addListener(scheduleReconcile);
chrome.tabs.onCreated.addListener(tab => {
  if (tab.active) scheduleReconcile();
});
chrome.tabs.onUpdated.addListener((tabId, changeInfo, tab) => {
  if (tab.active && (changeInfo.url || changeInfo.status === "complete")) scheduleReconcile();
});
chrome.tabs.onRemoved.addListener(tabId => {
  attachedTabs.delete(tabId);
  setPaused(tabId, false);
  scheduleReconcile();
});
chrome.windows.onFocusChanged.addListener(scheduleReconcile);
chrome.runtime.onInstalled.addListener(scheduleReconcile);
chrome.runtime.onStartup.addListener(scheduleReconcile);
scheduleReconcile();

async function sendCapture(tabId, requestId) {
  const item = pending.get(requestId);
  if (!item?.request || item.sent) return;
  item.sent = true;
  try {
    const curl = buildCurl(item.request, item.extraHeaders || {});
    const response = await fetch(API, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ curl, name: item.target.name })
    });
    if (!response.ok) throw new Error(await response.text());
    await setStatus(tabId, "OK", "#16a34a");
  } catch (error) {
    item.sent = false;
    await chrome.storage.local.set({ lastError: error.message, lastUpdated: new Date().toLocaleString() });
    await setStatus(tabId, "!", "#dc2626");
  } finally {
    setTimeout(() => pending.delete(requestId), 10000);
  }
}

chrome.debugger.onEvent.addListener(async (source, method, params) => {
  if (!source.tabId) return;
  if (method === "Network.requestWillBeSent") {
    const target = classifyUrl(params.request.url);
    if (!target) return;
    const previous = pending.get(params.requestId) || {};
    pending.set(params.requestId, { ...previous, request: params.request, target, sent: false });
    setTimeout(() => sendCapture(source.tabId, params.requestId), 400);
  } else if (method === "Network.requestWillBeSentExtraInfo") {
    const item = pending.get(params.requestId) || { sent: false };
    item.extraHeaders = params.headers || {};
    pending.set(params.requestId, item);
    await sendCapture(source.tabId, params.requestId);
  }
});
