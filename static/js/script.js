/* ==========================================================================
   Travel Go — Shared Frontend Utilities & Interactions
   ========================================================================== */

const TG = {
  formatINR(value) {
    const num = Math.round(Number(value) || 0);
    return "₹" + num.toLocaleString("en-IN");
  },

  escapeHtml(str) {
    return String(str ?? "")
      .replace(/&/g, "&amp;")
      .replace(/</g, "&lt;")
      .replace(/>/g, "&gt;")
      .replace(/"/g, "&quot;")
      .replace(/'/g, "&#39;");
  },

  formatDate(isoStr) {
    if (!isoStr) return "—";
    try {
      const d = new Date(isoStr.length === 10 ? isoStr + "T00:00:00" : isoStr);
      return d.toLocaleDateString("en-IN", {
        day: "numeric",
        month: "short",
        year: "numeric",
      });
    } catch {
      return isoStr;
    }
  },

  formatDateTime(isoStr) {
    if (!isoStr) return "—";
    try {
      const d = new Date(isoStr);
      return d.toLocaleString("en-IN", {
        day: "numeric",
        month: "short",
        hour: "2-digit",
        minute: "2-digit",
      });
    } catch {
      return isoStr;
    }
  },

  modeLabel(mode) {
    const map = { flight: "Flight", train: "Train", bus: "Bus", hotel: "Hotel" };
    return map[mode] || mode;
  },

  async api(url, options = {}) {
    const config = {
      headers: { "Content-Type": "application/json", ...(options.headers || {}) },
      credentials: "same-origin",
      ...options,
    };
    const res = await fetch(url, config);
    let data = {};
    try {
      data = await res.json();
    } catch {
      data = {};
    }
    if (!res.ok) {
      const err = new Error(data.error || `Request failed (${res.status})`);
      err.status = res.status;
      err.data = data;
      throw err;
    }
    return data;
  },

  toast(message, type = "info", duration = 4200) {
    let wrap = document.getElementById("toast-container");
    if (!wrap) {
      wrap = document.createElement("div");
      wrap.id = "toast-container";
      wrap.className = "toast-container";
      document.body.appendChild(wrap);
    }
    const el = document.createElement("div");
    el.className = `toast ${type}`;
    el.setAttribute("role", "status");
    el.textContent = message;
    wrap.appendChild(el);
    setTimeout(() => {
      el.style.opacity = "0";
      el.style.transform = "translateY(8px)";
      el.style.transition = "all 0.2s ease";
      setTimeout(() => el.remove(), 220);
    }, duration);
  },

  openModal(id) {
    const el = document.getElementById(id);
    if (el) el.classList.add("open");
  },

  closeModal(id) {
    const el = document.getElementById(id);
    if (el) el.classList.remove("open");
  },

  setUnreadBadge(count) {
    const badge = document.getElementById("nav-notif-badge");
    if (!badge) return;
    if (count > 0) {
      badge.textContent = count > 9 ? "9+" : String(count);
      badge.classList.remove("hidden");
    } else {
      badge.classList.add("hidden");
    }
  },

  showInlineAlert(elId, message, type = "error") {
    const el = document.getElementById(elId);
    if (!el) return;
    el.className = `alert-inline ${type}`;
    el.textContent = message;
  },

  hideInlineAlert(elId) {
    const el = document.getElementById(elId);
    if (!el) return;
    el.className = "alert-inline hidden";
    el.textContent = "";
  },
};

document.addEventListener("DOMContentLoaded", () => {
  // Mobile nav toggle
  const toggle = document.getElementById("nav-toggle");
  const links = document.getElementById("nav-links");
  if (toggle && links) {
    toggle.addEventListener("click", () => {
      links.classList.toggle("open");
    });
  }

  // Logout button
  const logoutBtn = document.getElementById("btn-logout");
  if (logoutBtn) {
    logoutBtn.addEventListener("click", async () => {
      try {
        await TG.api("/api/auth/logout", { method: "POST" });
        TG.toast("You have been signed out.", "info");
        setTimeout(() => (window.location.href = "/"), 350);
      } catch (err) {
        TG.toast(err.message, "error");
      }
    });
  }

  // Close modal on backdrop click or ESC
  document.querySelectorAll(".modal-backdrop").forEach((bd) => {
    bd.addEventListener("click", (e) => {
      if (e.target === bd) bd.classList.remove("open");
    });
  });
  document.addEventListener("keydown", (e) => {
    if (e.key === "Escape") {
      document.querySelectorAll(".modal-backdrop.open").forEach((bd) => {
        bd.classList.remove("open");
      });
    }
  });

  // Promo code click-to-copy
  document.querySelectorAll("[data-copy-promo]").forEach((btn) => {
    btn.addEventListener("click", async () => {
      const code = btn.getAttribute("data-copy-promo");
      try {
        await navigator.clipboard.writeText(code);
        TG.toast(`Promo code ${code} copied to clipboard.`, "success");
      } catch {
        TG.toast(`Use promo code: ${code} at checkout.`, "info");
      }
    });
  });

  // Unified Home Search Dock behavior
  const heroForm = document.getElementById("hero-search-form");
  if (heroForm) {
    const modeInput = document.getElementById("hero-mode-input");
    const grid = heroForm.querySelector(".search-form-grid");
    const originField = document.getElementById("hero-origin-field");
    const checkoutField = document.getElementById("hero-checkout-field");
    const dateLabel = document.getElementById("hero-date-label");
    const destLabel = document.getElementById("hero-dest-label");
    const guestsLabel = document.getElementById("hero-guests-label");

    const applyMode = (mode) => {
      modeInput.value = mode;
      const isHotel = mode === "hotel";
      grid.classList.toggle("is-hotel", isHotel);
      originField.classList.toggle("hidden", isHotel);
      checkoutField.classList.toggle("hidden", !isHotel);
      dateLabel.textContent = isHotel ? "Check-in" : "Departure";
      destLabel.textContent = isHotel ? "City or Hotel" : "To";
      guestsLabel.textContent = isHotel ? "Guests" : "Travellers";
    };

    document.querySelectorAll(".mode-tab[data-mode]").forEach((tab) => {
      tab.addEventListener("click", () => {
        document.querySelectorAll(".mode-tab[data-mode]").forEach((t) => t.classList.remove("active"));
        tab.classList.add("active");
        applyMode(tab.getAttribute("data-mode"));
      });
    });

    heroForm.addEventListener("submit", (e) => {
      e.preventDefault();
      const params = new URLSearchParams();
      params.set("mode", modeInput.value || "flight");
      const origin = document.getElementById("hero-origin").value.trim();
      const dest = document.getElementById("hero-destination").value.trim();
      const date = document.getElementById("hero-date").value;
      const checkout = document.getElementById("hero-checkout").value;
      const guests = document.getElementById("hero-guests").value;
      if (modeInput.value !== "hotel" && origin) params.set("origin", origin);
      if (dest) params.set("destination", dest);
      if (date) params.set("date", date);
      if (modeInput.value === "hotel" && checkout) params.set("checkout", checkout);
      if (guests) params.set("guests", guests);
      window.location.href = "/search?" + params.toString();
    });
  }
});
