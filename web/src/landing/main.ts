type OsTabId = "windows" | "macos" | "linux";

function detectInitialOsTab(): OsTabId {
  const uaData = (
    navigator as Navigator & { userAgentData?: { platform?: string } }
  ).userAgentData;
  const platform = (uaData?.platform ?? "").toLowerCase();
  if (platform.includes("win")) return "windows";
  if (platform.includes("mac")) return "macos";
  if (platform.includes("linux")) return "linux";

  const ua = navigator.userAgent.toLowerCase();
  const navPlatform = (navigator.platform ?? "").toLowerCase();
  if (ua.includes("android") || ua.includes("iphone") || ua.includes("ipad")) {
    return "windows";
  }
  if (navPlatform.includes("mac") || ua.includes("mac")) return "macos";
  if (navPlatform.includes("linux") || ua.includes("linux")) return "linux";
  return "windows";
}

function setupTabs(root: HTMLElement, initialTab?: string) {
  const tabs = Array.from(
    root.querySelectorAll<HTMLButtonElement>('[role="tab"][data-tab]'),
  ).filter((el) => el.closest("[data-tabs]") === root);
  const panels = Array.from(
    root.querySelectorAll<HTMLElement>('[role="tabpanel"][data-panel]'),
  ).filter((el) => el.closest("[data-tabs]") === root);
  if (tabs.length === 0) return;

  const selectTab = (tabId: string, moveFocus = false, scroll = true) => {
    let selectedTab: HTMLButtonElement | undefined;
    for (const tab of tabs) {
      const active = tab.dataset.tab === tabId;
      tab.setAttribute("aria-selected", String(active));
      tab.tabIndex = active ? 0 : -1;
      tab.toggleAttribute("focusgroupstart", active);
      if (active) selectedTab = tab;
    }

    for (const panel of panels) {
      if (panel.dataset.panel === tabId) {
        panel.removeAttribute("hidden");
      } else {
        panel.setAttribute("hidden", "until-found");
      }
    }

    if (selectedTab) {
      if (scroll) {
        selectedTab.scrollIntoView({ block: "nearest", inline: "nearest" });
      }
      if (moveFocus) selectedTab.focus();
    }
  };

  for (const tab of tabs) {
    tab.addEventListener("click", () => {
      const id = tab.dataset.tab;
      if (id) selectTab(id);
    });
  }

  const tablist = Array.from(
    root.querySelectorAll<HTMLElement>('[role="tablist"]'),
  ).find((el) => el.closest("[data-tabs]") === root);
  tablist?.addEventListener("keydown", (e) => {
    const idx = tabs.findIndex(
      (tab) => tab.getAttribute("aria-selected") === "true",
    );
    if (idx < 0) return;

    let nextIdx: number | null = null;
    if (e.key === "ArrowRight") nextIdx = (idx + 1) % tabs.length;
    else if (e.key === "ArrowLeft")
      nextIdx = (idx - 1 + tabs.length) % tabs.length;
    else if (e.key === "Home") nextIdx = 0;
    else if (e.key === "End") nextIdx = tabs.length - 1;

    if (nextIdx !== null) {
      e.preventDefault();
      const target = tabs[nextIdx]?.dataset.tab;
      if (target) selectTab(target, true);
    }
  });

  // Sync tab selection when native Find-in-page reveals a hidden="until-found" panel.
  root.addEventListener("beforematch", (event) => {
    if (!(event.target instanceof Element)) return;
    let panel = event.target.closest<HTMLElement>(
      '[role="tabpanel"][data-panel]',
    );
    while (panel && panel.closest("[data-tabs]") !== root) {
      panel =
        panel.parentElement?.closest<HTMLElement>(
          '[role="tabpanel"][data-panel]',
        ) ?? null;
    }
    const id = panel?.dataset.panel;
    if (id) selectTab(id);
  });

  if (initialTab) selectTab(initialTab, false, false);
}

function setupAllTabs() {
  for (const root of document.querySelectorAll<HTMLElement>("[data-tabs]")) {
    setupTabs(
      root,
      root.dataset.tabs === "os" ? detectInitialOsTab() : undefined,
    );
  }
}

function setupCopyCommands() {
  const timers = new WeakMap<
    HTMLButtonElement,
    ReturnType<typeof setTimeout>
  >();
  let lastMessage = "";

  const report = (button: HTMLButtonElement, ok: boolean) => {
    const tip = button.nextElementSibling;
    clearTimeout(timers.get(button));
    button.removeAttribute("data-copied");
    button.removeAttribute("data-failed");

    let message = ok ? "Copied" : "Copy failed";
    if (message === lastMessage) message += "\u00A0";
    lastMessage = message;

    if (tip) tip.textContent = "";
    void button.offsetWidth;
    button.setAttribute(ok ? "data-copied" : "data-failed", "");
    requestAnimationFrame(() => {
      if (tip) tip.textContent = message;
    });

    timers.set(
      button,
      setTimeout(() => {
        button.removeAttribute("data-copied");
        button.removeAttribute("data-failed");
        if (tip) tip.textContent = "";
      }, 2000),
    );
  };

  const copyFromTarget = async (
    button: HTMLButtonElement,
    target: HTMLElement,
  ) => {
    const text =
      target instanceof HTMLInputElement ||
      target instanceof HTMLTextAreaElement
        ? target.value
        : target.innerText.trim();
    if (!text) return;
    try {
      await navigator.clipboard.writeText(text);
      report(button, true);
    } catch {
      report(button, false);
    }
  };

  if ("CommandEvent" in window) {
    document.addEventListener(
      "command",
      (event) => {
        const cmdEvent = event as Event & {
          command?: string;
          source?: Element | null;
        };
        if (!cmdEvent.command?.startsWith("--copy")) return;
        const button = cmdEvent.source;
        const target = cmdEvent.target;
        if (
          !(button instanceof HTMLButtonElement) ||
          !(target instanceof HTMLElement)
        ) {
          return;
        }
        void copyFromTarget(button, target);
      },
      true,
    );
    return;
  }

  document.addEventListener("click", (event) => {
    if (event.defaultPrevented) return;
    if (!(event.target instanceof Element)) return;
    const button = event.target.closest('button[command^="--copy"]');
    if (!(button instanceof HTMLButtonElement)) return;
    const targetId = button.getAttribute("commandfor");
    if (!targetId) return;
    const target = document.getElementById(targetId);
    if (target) void copyFromTarget(button, target);
  });
}

setupAllTabs();
setupCopyCommands();
