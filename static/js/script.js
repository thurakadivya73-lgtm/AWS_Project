/* ============================================================================
   StyleLane Inventory Management Cloud — Shared Frontend Utilities & API Client
   Zero credentials, zero AWS keys — communicates strictly with Flask REST APIs.
   ============================================================================ */

const StyleLane = (() => {
  const escapeHtml = (value) => {
    if (value === null || value === undefined) return "";
    return String(value)
      .replace(/&/g, "&amp;")
      .replace(/</g, "&lt;")
      .replace(/>/g, "&gt;")
      .replace(/"/g, "&quot;")
      .replace(/'/g, "&#039;");
  };

  const fmtCurrency = (num) => {
    const n = Number(num || 0);
    return new Intl.NumberFormat("en-US", {
      style: "currency",
      currency: "USD",
      maximumFractionDigits: n % 1 === 0 ? 0 : 2,
    }).format(n);
  };

  const fmtNumber = (num) => new Intl.NumberFormat("en-US").format(Number(num || 0));

  const fmtDate = (iso) => {
    if (!iso) return "—";
    const d = new Date(iso);
    if (Number.isNaN(d.getTime())) return iso;
    return d.toLocaleString("en-US", {
      month: "short",
      day: "numeric",
      hour: "2-digit",
      minute: "2-digit",
    });
  };

  const toast = (message, type = "info", duration = 4200) => {
    let wrap = document.getElementById("toast-container");
    if (!wrap) {
      wrap = document.createElement("div");
      wrap.id = "toast-container";
      wrap.className = "toast-container";
      document.body.appendChild(wrap);
    }
    const el = document.createElement("div");
    el.className = `toast ${type}`;
    el.textContent = message;
    wrap.appendChild(el);
    setTimeout(() => {
      el.style.opacity = "0";
      el.style.transition = "opacity 0.25s ease";
      setTimeout(() => el.remove(), 260);
    }, duration);
  };

  const api = async (url, options = {}) => {
    const cfg = {
      headers: { "Content-Type": "application/json", ...(options.headers || {}) },
      credentials: "same-origin",
      ...options,
    };
    if (cfg.body && typeof cfg.body === "object") {
      cfg.body = JSON.stringify(cfg.body);
    }
    const res = await fetch(url, cfg);
    const contentType = res.headers.get("content-type") || "";
    const payload = contentType.includes("application/json") ? await res.json() : await res.text();
    if (!res.ok) {
      const msg = (payload && payload.error) || `Request failed (${res.status})`;
      throw new Error(msg);
    }
    return payload;
  };

  const stockBadge = (status) => {
    if (status === "out") return `<span class="badge badge-out">Out of Stock</span>`;
    if (status === "low") return `<span class="badge badge-low">Low Stock</span>`;
    return `<span class="badge badge-healthy">In Stock</span>`;
  };

  const shipmentBadge = (status) => {
    const cls = String(status || "")
      .toLowerCase()
      .replace(/\s+/g, "-");
    return `<span class="badge badge-${escapeHtml(cls)}">${escapeHtml(status)}</span>`;
  };

  const alertBadge = (severity) => {
    const s = String(severity || "info").toLowerCase();
    return `<span class="badge badge-${escapeHtml(s)}">${escapeHtml(s.toUpperCase())}</span>`;
  };

  const openModal = (id) => {
    const el = document.getElementById(id);
    if (el) el.classList.add("open");
  };

  const closeModal = (id) => {
    const el = document.getElementById(id);
    if (el) el.classList.remove("open");
  };

  const setupModals = () => {
    document.querySelectorAll(".modal-backdrop").forEach((backdrop) => {
      backdrop.addEventListener("click", (e) => {
        if (e.target === backdrop) backdrop.classList.remove("open");
      });
    });
    document.querySelectorAll("[data-close-modal]").forEach((btn) => {
      btn.addEventListener("click", () => closeModal(btn.getAttribute("data-close-modal")));
    });
  };

  const setupTabs = () => {
    document.querySelectorAll(".tab-btn").forEach((btn) => {
      btn.addEventListener("click", () => {
        const group = btn.closest("[data-tab-group]") || document;
        const target = btn.getAttribute("data-tab");
        group.querySelectorAll(".tab-btn").forEach((b) => b.classList.remove("active"));
        btn.classList.add("active");
        document.querySelectorAll(".tab-pane").forEach((p) => {
          p.classList.toggle("active", p.id === target);
        });
      });
    });
  };

  const demoLogin = async (role) => {
    try {
      const res = await api("/api/auth/demo-login", {
        method: "POST",
        body: { role },
      });
      toast(`Signed in as ${res.user.name} (${role})`, "success", 2000);
      window.location.href = res.redirect || "/";
    } catch (err) {
      toast(err.message, "error");
    }
  };

  const logout = async () => {
    try {
      await api("/api/auth/logout", { method: "POST" });
      window.location.href = "/";
    } catch (err) {
      toast(err.message, "error");
    }
  };

  document.addEventListener("DOMContentLoaded", () => {
    setupModals();
    setupTabs();

    const toggle = document.getElementById("nav-toggle");
    const links = document.getElementById("nav-links");
    if (toggle && links) {
      toggle.addEventListener("click", () => links.classList.toggle("open"));
    }

    const logoutBtn = document.getElementById("btn-logout");
    if (logoutBtn) logoutBtn.addEventListener("click", logout);

    document.querySelectorAll("[data-demo-role]").forEach((btn) => {
      btn.addEventListener("click", () => demoLogin(btn.getAttribute("data-demo-role")));
    });
  });

  return {
    escapeHtml,
    fmtCurrency,
    fmtNumber,
    fmtDate,
    toast,
    api,
    stockBadge,
    shipmentBadge,
    alertBadge,
    openModal,
    closeModal,
    demoLogin,
    logout,
  };
})();
