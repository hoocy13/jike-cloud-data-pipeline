(() => {
  const dateFormat = new Intl.DateTimeFormat("sv-SE", { timeZone: "Asia/Shanghai" });
  const dateAt = daysAgo => dateFormat.format(Date.now() - daysAgo * 86400000);
  const visible = element => !!element?.getClientRects().length;
  const find = (root, selector, label) => [...root.querySelectorAll(selector)]
    .find(element => visible(element) && element.textContent.trim() === label);

  async function waitFor(read, message) {
    for (let attempt = 0; attempt < 80; attempt += 1) {
      const result = read();
      if (result) return result;
      await new Promise(resolve => setTimeout(resolve, 250));
    }
    throw new Error(message);
  }

  async function collect() {
    await waitFor(
      () => find(document, "button", "导出多日数据"), "库存分析页面未就绪"
    );
    const end = dateAt(1);
    const start = dateAt(4);
    const claim = await chrome.runtime.sendMessage({ action: "stockAnalysisClaim", end });
    if (!claim?.ok || !claim.run) return;
    try {
      const warehouse = find(document, "label", "直营仓");
      const query = find(document, "button", "查询");
      if (!warehouse || !query) throw new Error("找不到直营仓或查询按钮");
      warehouse.click();
      if (!warehouse.querySelector("input")?.checked) throw new Error("直营仓未选中");
      query.click();
      const startInput = await waitFor(
        () => {
          const input = document.querySelector('input[placeholder="开始日期"]');
          if (visible(input)) return input;
          const button = find(document, "button", "导出多日数据");
          if (button && !button.disabled) button.click();
          return null;
        }, "导出日期弹窗未打开"
      );
      startInput.dispatchEvent(new MouseEvent("mousedown", { bubbles: true, cancelable: true }));
      startInput.focus();
      startInput.dispatchEvent(new MouseEvent("mouseup", { bubbles: true }));
      startInput.click();
      for (const day of [start, end]) {
        const cell = await waitFor(
          () => [...document.querySelectorAll(`td.auxo-picker-cell-in-view[title="${day}"]`)].find(visible),
          `日历里无法选择 ${day}`
        );
        (cell.querySelector(".auxo-picker-cell-inner") || cell).click();
      }
      const endInput = document.querySelector('input[placeholder="结束日期"]');
      const dialog = startInput.closest('[role="dialog"]');
      const confirm = dialog && find(dialog, "button", "确定");
      if (!confirm || startInput.value !== start.replaceAll("-", "/")
          || endInput?.value !== end.replaceAll("-", "/")) {
        throw new Error("导出日期与预期的连续四天不符");
      }
      await chrome.runtime.sendMessage({ action: "stockAnalysisExporting", end });
      confirm.click();
    } catch (error) {
      await chrome.runtime.sendMessage({ action: "stockAnalysisFailed", end, error: error.message });
    }
  }

  if (document.visibilityState === "visible") collect().catch(() => {});
  else document.addEventListener("visibilitychange", () => {
    if (document.visibilityState === "visible") collect().catch(() => {});
  }, { once: true });
})();
