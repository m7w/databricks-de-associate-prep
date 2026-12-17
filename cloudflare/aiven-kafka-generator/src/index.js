export default {
  async scheduled(event, env, ctx) {
    ctx.waitUntil(runGenerator(env));
  },
};

// Reads config.json from R2 if present, falling back to wrangler.toml [vars]
async function loadConfig(env) {
  const defaults = {
    env_prefix: env.ENV_PREFIX || "dev",
    topic_name: env.TOPIC_NAME || "dev_raw_events",
    enabled: true,
  };

  try {
    const obj = await env.CUSTOMERS_BUCKET.get("config.json");
    if (!obj) return defaults;
    const data = await obj.json();
    return { ...defaults, ...data };
  } catch {
    return defaults;
  }
}

// Parses a single CSV line, respecting double-quoted fields with commas
function parseCsvLine(line) {
  const result = [];
  let current = "";
  let inQuotes = false;

  for (let i = 0; i < line.length; i++) {
    const char = line[i];

    if (char === '"') {
      if (inQuotes && line[i + 1] === '"') {
        current += '"';
        i++;
      } else {
        inQuotes = !inQuotes;
      }
    } else if (char === "," && !inQuotes) {
      result.push(current.trim());
      current = "";
    } else {
      current += char;
    }
  }
  result.push(current.trim());
  return result;
}

async function getSFActiveCustomerIds(env) {
  const tokenUrl = `${env.SF_INSTANCE_URL}/services/oauth2/token`;
  const params = new URLSearchParams({
    grant_type: "client_credentials",
    client_id: env.SF_CLIENT_ID,
    client_secret: env.SF_CLIENT_SECRET,
  });

  const tokenRes = await fetch(tokenUrl, {
    method: "POST",
    headers: {
      "Content-Type": "application/x-www-form-urlencoded",
    },
    body: params,
  });

  if (!tokenRes.ok) {
    const errText = await tokenRes.text();
    throw new Error(`Salesforce OAuth error (${tokenRes.status}): ${errText}`);
  }

  const tokenData = await tokenRes.json();
  const accessToken = tokenData.access_token;
  const instanceUrl = tokenData.instance_url || env.SF_INSTANCE_URL;

  const query = encodeURIComponent(
    "SELECT Id FROM Contact WHERE IsDeleted = false",
  );
  const queryUrl = `${instanceUrl}/services/data/v60.0/query?q=${query}`;

  const queryRes = await fetch(queryUrl, {
    headers: {
      Authorization: `Bearer ${accessToken}`,
    },
  });

  if (!queryRes.ok) {
    const errText = await queryRes.text();
    throw new Error(`Salesforce Query error (${queryRes.status}): ${errText}`);
  }

  const queryData = await queryRes.json();
  const contactIds = (queryData.records || []).map((record) => record.Id);

  return contactIds;
}

async function getCsvActiveCustomerIds(env, envPrefix) {
  const prefix = `${envPrefix}/customers/`;
  const listed = await env.CUSTOMERS_BUCKET.list({ prefix });

  const today = new Date().toISOString().split("T")[0]; // YYYY-MM-DD
  const records = [];

  for (const obj of listed.objects) {
    if (!obj.key.endsWith(".csv")) continue;

    const file = await env.CUSTOMERS_BUCKET.get(obj.key);
    if (!file) continue;

    const text = await file.text();
    const lines = text.trim().split(/\r?\n/);

    const headers = parseCsvLine(lines[0]).map((h) => h.toLowerCase());

    // Skip header row (customer_id,name,address,operation,process_date)
    for (let i = 1; i < lines.length; i++) {
      if (!lines[i].trim()) continue;

      const cols = parseCsvLine(lines[i]);
      if (cols.length < 5) continue;

      const row = Object.fromEntries(headers.map((h, idx) => [h, cols[idx]]));
      const {
        customer_id: customerId,
        operation,
        process_date: processDate,
      } = row;
      if (!customerId || !operation || !processDate) continue;

      if (processDate <= today) {
        records.push({
          customerId,
          operation: operation.toUpperCase(),
          processDate,
          uploaded: obj.uploaded.getTime(),
          rowIndex: i,
        });
      }
    }
  }

  records.sort((a, b) => {
    if (a.processDate !== b.processDate) {
      return a.processDate.localeCompare(b.processDate);
    }
    if (a.uploaded !== b.uploaded) {
      return a.uploaded - b.uploaded;
    }
    return a.rowIndex - b.rowIndex;
  });

  const activeIds = new Set();
  for (const rec of records) {
    if (rec.operation === "DELETE") {
      activeIds.delete(rec.customerId);
    } else if (["NEW", "UPDATE", "UPSERT"].includes(rec.operation)) {
      activeIds.add(rec.customerId);
    }
  }

  return Array.from(activeIds);
}

function createEvent(activeCustomerIds) {
  const r = Math.random();
  const currency = r < 0.475 ? "USD" : r < 0.95 ? "BYN" : "EUR";
  const randomCustomerId =
    activeCustomerIds[Math.floor(Math.random() * activeCustomerIds.length)];

  const minAmount = currency === "BYN" ? 50 : 20;
  const maxAmount = currency === "BYN" ? 100 : 30;

  return {
    key: crypto.randomUUID(),
    value: {
      event_id: crypto.randomUUID(),
      customer_id: randomCustomerId,
      amount: Number(
        (Math.random() * (maxAmount - minAmount) + minAmount).toFixed(2),
      ),
      currency,
      date: new Date().toISOString().split("T")[0],
    },
  };
}

async function sendBatch(env, topicName, activeCustomerIds, count) {
  const records = Array.from({ length: count }, () =>
    createEvent(activeCustomerIds),
  );

  const auth = btoa(`${env.KAFKA_USER}:${env.KAFKA_PASSWORD}`);
  const url = `${env.KAFKA_REST_URL}/topics/${topicName}`;

  const response = await fetch(url, {
    method: "POST",
    headers: {
      "Content-Type": "application/vnd.kafka.json.v2+json",
      Authorization: `Basic ${auth}`,
    },
    body: JSON.stringify({ records }),
  });

  if (!response.ok) {
    const errText = await response.text();
    throw new Error(`Karapace error (${response.status}): ${errText}`);
  }
}

async function runGenerator(env) {
  const config = await loadConfig(env);

  if (!config.enabled) {
    console.log("Generator disabled via config.json. Skipping.");
    return;
  }

  const csvActiveIds = await getCsvActiveCustomerIds(env, config.env_prefix);
  let sfActiveIds = [];
  try {
    sfActiveIds = await getSFActiveCustomerIds(env);
  } catch (err) {
    console.error("Failed to fetch Salesforce active customer IDs:", err);
  }

  const activeCustomerIds = Array.from(
    new Set([...csvActiveIds, ...sfActiveIds]),
  );

  if (activeCustomerIds.length === 0) {
    console.log(
      `No active customers found under '${config.env_prefix}/customers/' for current date. Skipping.`,
    );
    return;
  }

  // Send 3 events at 0s, wait 12–18s, then send 2 more events
  await sendBatch(env, config.topic_name, activeCustomerIds, 3);
  const delayMs = (Math.floor(Math.random() * 7) + 12) * 1000;
  await new Promise((resolve) => setTimeout(resolve, delayMs));
  await sendBatch(env, config.topic_name, activeCustomerIds, 2);
}
