(function () {
  const badge = document.getElementById("wasmStatus");
  const term = document.getElementById("terminalOut");
  const clockDisplay = document.getElementById("clockDisplay");
  const activeAlgo = document.getElementById("activeAlgo");
  const algoEl = document.getElementById("algo");
  const winEl = document.getElementById("windowMs");
  const limitEl = document.getElementById("limitVal");
  const burstEl = document.getElementById("burstVal");
  const keyEl = document.getElementById("clientKey");
  const countEl = document.getElementById("reqCount");

  function baseParams() {
    return {
      algorithm: algoEl.value,
      limit: parseInt(limitEl.value || "5", 10),
      burst: parseInt(burstEl.value || "5", 10),
      window_ms: parseInt(winEl.value || "1000", 10),
      client_key: keyEl.value
    };
  }

  function dispatch(extra) {
    if (typeof window.jmjDemoDispatch !== "function") return;
    const req = Object.assign(baseParams(), extra);
    const res = JSON.parse(window.jmjDemoDispatch(JSON.stringify(req)));
    activeAlgo.textContent = res.algorithm;
    clockDisplay.textContent = "t = +" + res.now_ms + "ms";
    term.textContent = res.trace_log;
    if (res.metrics) {
      document.getElementById("mAllowed").textContent = res.metrics.allowed_total;
      document.getElementById("mRejected").textContent = res.metrics.rejected_total;
      document.getElementById("mTracked").textContent = res.metrics.tracked_keys;
      document.getElementById("mEvicted").textContent = res.metrics.evicted_keys;
    }
  }

  document.getElementById("firePrimary").addEventListener("click", () => {
    dispatch({ count: parseInt(countEl.value || "7", 10) });
  });

  algoEl.addEventListener("change", () => dispatch({ action: "reset" }));

  document.querySelectorAll("[data-action]").forEach((btn) => {
    btn.addEventListener("click", () => {
      const act = btn.dataset.action;
      if (act === "burst") dispatch({ count: parseInt(countEl.value || "7", 10) });
      else if (act === "adv250") dispatch({ advance_ms: 250, count: 0 });
      else if (act === "adv1000") dispatch({ advance_ms: 1000, count: 0 });
      else if (act === "boundary") dispatch({ action: "boundary_demo" });
      else if (act === "evict") dispatch({ action: "evict" });
      else if (act === "reset") dispatch({ action: "reset" });
    });
  });

  async function bootWasm() {
    try {
      const go = new Go();
      const result = await WebAssembly.instantiateStreaming(fetch("./demo.wasm"), go.importObject);
      go.run(result.instance);
      badge.textContent = "Go 1.27 WASM Active";
      badge.classList.add("ready");
      dispatch({ count: 7 });
    } catch (err) {
      badge.textContent = "WASM Load Failed";
      term.textContent = "Unable to load demo.wasm: " + err.message;
    }
  }

  bootWasm();
})();
