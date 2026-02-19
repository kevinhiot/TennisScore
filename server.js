// ─────────────────────────────────────────────
// server.js
// Serveur WebSocket pour synchronisation du score tennis
// Node.js + ws
//
// Installation : npm install ws
// Lancement    : node server.js
// ─────────────────────────────────────────────

const WebSocket = require("ws");

const PORT = process.env.PORT || 8080;
const wss = new WebSocket.Server({ port: PORT });

// ─────────────────────────────────────────────
// STOCKAGE DES SESSIONS
// ─────────────────────────────────────────────

// sessions = { "4827": { clients: [ws1, ws2], state: matchState | null } }
const sessions = {};

// Génère un code de session à 4 chiffres unique
function generateCode() {
  let code;
  do {
    code = String(Math.floor(1000 + Math.random() * 9000));
  } while (sessions[code]);
  return code;
}

// Nettoie les sessions vides
function cleanSession(code) {
  if (!sessions[code]) return;
  const alive = sessions[code].clients.filter(
    (c) => c.readyState === WebSocket.OPEN
  );
  if (alive.length === 0) {
    delete sessions[code];
    console.log(`[Session ${code}] supprimée (vide)`);
  } else {
    sessions[code].clients = alive;
  }
}

// Envoie un message JSON à un client
function send(ws, payload) {
  if (ws.readyState === WebSocket.OPEN) {
    ws.send(JSON.stringify(payload));
  }
}

// Relaie un message à tous les autres clients de la session
function broadcast(code, senderWs, payload) {
  if (!sessions[code]) return;
  sessions[code].clients.forEach((client) => {
    if (client !== senderWs && client.readyState === WebSocket.OPEN) {
      client.send(JSON.stringify(payload));
    }
  });
}

// ─────────────────────────────────────────────
// GESTION DES CONNEXIONS
// ─────────────────────────────────────────────

wss.on("connection", (ws) => {
  console.log("[Serveur] Nouveau client connecté");

  ws.on("message", (raw) => {
    let msg;
    try {
      msg = JSON.parse(raw);
    } catch {
      send(ws, { type: "error", message: "JSON invalide" });
      return;
    }

    const { type, code } = msg;

    // ── CREATE : créer une nouvelle session ──
    if (type === "create") {
      const newCode = generateCode();
      sessions[newCode] = { clients: [ws], state: null };
      ws.sessionCode = newCode;
      send(ws, { type: "created", code: newCode });
      console.log(`[Session ${newCode}] créée`);
      return;
    }

    // ── JOIN : rejoindre une session existante ──
    if (type === "join") {
      if (!code) {
        send(ws, { type: "error", message: "Code manquant" });
        return;
      }
      const session = sessions[code];
      if (!session) {
        send(ws, { type: "error", message: "Session introuvable" });
        return;
      }
      if (session.clients.length >= 2) {
        send(ws, { type: "error", message: "Session pleine" });
        return;
      }

      session.clients.push(ws);
      ws.sessionCode = code;

      // Envoyer l'état actuel du match au nouveau client (s'il existe)
      send(ws, {
        type: "joined",
        code,
        state: session.state ?? null,
      });

      // Informer l'autre client qu'un adversaire a rejoint
      broadcast(code, ws, { type: "opponent_joined" });
      console.log(`[Session ${code}] joueur 2 a rejoint`);
      return;
    }

    // ── POINT : un joueur a marqué un point ──
    if (type === "point") {
      const session = sessions[msg.code];
      if (!session) {
        send(ws, { type: "error", message: "Session introuvable" });
        return;
      }
      // Sauvegarder le nouvel état
      session.state = msg.state ?? null;

      // Relayer à l'autre client
      broadcast(msg.code, ws, {
        type: "point",
        scorer: msg.scorer,   // 0 ou 1
        state: msg.state,     // état complet du match sérialisé
      });
      return;
    }

    // ── SYNC : demander l'état actuel (reconnexion) ──
    if (type === "sync") {
      const session = sessions[msg.code];
      if (!session) {
        send(ws, { type: "error", message: "Session introuvable" });
        return;
      }
      send(ws, { type: "state", state: session.state ?? null });
      return;
    }

    // ── RESET : réinitialiser le match ──
    if (type === "reset") {
      const session = sessions[msg.code];
      if (!session) return;
      session.state = null;
      broadcast(msg.code, ws, { type: "reset" });
      return;
    }

    send(ws, { type: "error", message: `Type inconnu : ${type}` });
  });

  // ── Déconnexion ──
  ws.on("close", () => {
    const code = ws.sessionCode;
    if (code) {
      broadcast(code, ws, { type: "opponent_left" });
      cleanSession(code);
      console.log(`[Session ${code}] un client déconnecté`);
    }
  });

  ws.on("error", (err) => {
    console.error("[Erreur WebSocket]", err.message);
  });
});

console.log(`✅ Serveur tennis démarré sur le port ${PORT}`);


// ─────────────────────────────────────────────
// PING / KEEPALIVE (évite les déconnexions)
// ─────────────────────────────────────────────

setInterval(() => {
  wss.clients.forEach((ws) => {
    if (ws.readyState === WebSocket.OPEN) {
      ws.ping();
    }
  });
}, 30_000);
