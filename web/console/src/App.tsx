import { useState } from "react";
import { AdminPage } from "./AdminPage";
import { ensureDevToken, setToken } from "./api";
import { TopologyPage } from "./TopologyPage";

type Tab = "topology" | "admin";

export function App() {
  const [tab, setTab] = useState<Tab>("topology");
  const [token, setTokenDraft] = useState(() => ensureDevToken());

  return (
    <div className="app">
      <header className="topbar">
        <h1>open-message Console</h1>
        <nav>
          <button
            type="button"
            className={`nav ${tab === "topology" ? "active" : ""}`}
            onClick={() => setTab("topology")}
          >
            拓扑
          </button>
          <button
            type="button"
            className={`nav ${tab === "admin" ? "active" : ""}`}
            onClick={() => setTab("admin")}
          >
            运维
          </button>
        </nav>
        <div className="token-box">
          <label className="muted" htmlFor="tok">
            Bearer
          </label>
          <input
            id="tok"
            type="password"
            value={token}
            placeholder="OM_CONSOLE_TOKEN / AUTH_TOKEN"
            onChange={(e) => setTokenDraft(e.target.value)}
          />
          <button
            type="button"
            className="secondary"
            onClick={() => {
              setToken(token.trim());
            }}
          >
            保存
          </button>
        </div>
      </header>
      <main>{tab === "topology" ? <TopologyPage /> : <AdminPage />}</main>
    </div>
  );
}
