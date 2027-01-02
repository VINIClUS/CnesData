import { StrictMode } from "react";
import { createRoot } from "react-dom/client";

import { App } from "@/App";
import "./styles.css";

// Canceling keeps the router from reloading the page when a route chunk fails to download:
// offline that reload would replace the open app with the browser error page.
window.addEventListener("vite:preloadError", (event) => event.preventDefault());

const root = document.getElementById("root");
if (!root) throw new Error("missing #root");
createRoot(root).render(
  <StrictMode>
    <App />
  </StrictMode>,
);
