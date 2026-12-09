export default {
  async fetch(request, env, ctx) {
    if (request.method !== "POST") {
      return new Response("Method Not Allowed", { status: 405 });
    }

    const authHeader = request.headers.get("Authorization");
    if (!authHeader || !authHeader.startsWith("Basic ")) {
      return new Response("Unauthorized: Missing Credentials", {
        status: 401,
        headers: { "WWW-Authenticate": 'Basic realm="Databricks Webhook"' },
      });
    }

    const base64Credentials = authHeader.split(" ")[1];
    const credentials = atob(base64Credentials);
    const [username, password] = credentials.split(":");

    if (username !== env.WEBHOOK_USER || password !== env.WEBHOOK_PASS) {
      return new Response("Forbidden: Invalid Credentials", { status: 403 });
    }

    const escapeHtml = (str) =>
      String(str)
        .replace(/&/g, "&amp;")
        .replace(/</g, "&lt;")
        .replace(/>/g, "&gt;");

    try {
      const data = await request.json();
      let message = "";

      if (data.job) {
        const emoji = data.event_type?.includes("on_failure") ? "❌" : "✅";
        message =
          `${emoji} <b>Databricks Job Alert</b>\n\n` +
          `<b>Event:</b> <code>${data.event_type}\n</code>` +
          `<b>Job ID:</b> <code>${data.job.job_id}\n</code>` +
          `<b>Run ID:</b> <a href="${env.WORKSPACE_URL}/jobs/${data.job.job_id}/runs/${data.run.run_id}">${data.run.run_id}</a>`;

        if ("task" in data) {
          message += `\n<b>Task name:</b> <code>${data.task.task_key}</code>`;
        }
      } else if (data.event === "alert_state_change" && data.alert?.alert) {
        const a = data.alert.alert;
        const state = a.evaluations?.[0]?.state;
        const emoji = state === "TRIGGERED" ? "🚨" : "✅";
        const url = `${data.url_base.replace("/sql", `/sql/alerts-v2/${a.id}`)}`;

        message =
          `${emoji} <b>Databricks Alert (${state})</b>\n\n` +
          `<b>Alert:</b> <a href="${url}">${a.name}</a>`;
      } else {
        // --- Fallback ---
        message = `ℹ️ <b>Databricks Notification</b>\n\n<pre>${escapeHtml(
          JSON.stringify(data, null, 2).slice(0, 3000),
        )}</pre>`;
      }
      const tgUrl = `https://api.telegram.org/bot${env.TELEGRAM_BOT_TOKEN}/sendMessage`;
      const tgResponse = await fetch(tgUrl, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          chat_id: env.TELEGRAM_CHAT_ID,
          text: message,
          parse_mode: "HTML",
          disable_web_page_preview: true,
        }),
      });

      if (!tgResponse.ok) {
        const errorText = await tgResponse.text();
        return new Response(`Failed to send to Telegram: ${errorText}`, {
          status: 502,
        });
      }

      return new Response("OK", { status: 200 });
    } catch (err) {
      return new Response(`Bad Request: ${err.message}`, { status: 400 });
    }
  },
};
