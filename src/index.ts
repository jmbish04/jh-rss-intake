
import { Hono } from 'hono';
import { cors } from 'hono/cors';
import { Ai } from '@cloudflare/ai';
import { XMLParser } from 'fast-xml-parser';

// Define Cloudflare Bindings
type Bindings = {
  DB: D1Database;
  AGENT_ENRICH_QUEUE: Queue;
  AI: Ai;
  BROWSER: Fetcher;
};

// Database Models
type Company = {
  id: string;
  name: string;
  description?: string;
  industry?: string;
  stability_score?: number;
  pay_grade?: string;
  website_url?: string;
  careers_url?: string;
  rss_feed_url?: string;
  created_at: string;
  updated_at: string;
};

type Job = {
  id: string;
  company_id: string;
  title: string;
  link: string;
  pub_date?: string;
  description?: string;
  raw_data?: string;
  indexed_at: string;
};

const app = new Hono<{ Bindings: Bindings }>();

// CORS middleware
app.use('/api/*', cors());

// --- AUDIT LOG HELPER ---
type ActionType =
  | 'API_POST_COMPANY'
  | 'CRON_RSS_SYNC'
  | 'AGENT_ENRICH'
  | 'API_GET_COMPANIES'
  | 'API_GET_COMPANY'
  | 'API_GET_JOBS'
  | 'API_RUN_SYNC'
  | 'HEALTH_CHECK';

type LogStatus = 'SUCCESS' | 'FAILURE';

const logAudit = async (
  db: D1Database,
  action_type: ActionType,
  status: LogStatus,
  message: string,
  payload: object | null = null
) => {
  try {
    const stmt = db.prepare(
      'INSERT INTO audit_log (action_type, status, message, payload) VALUES (?, ?, ?, ?)'
    );
    await stmt.bind(action_type, status, message, payload ? JSON.stringify(payload) : null).run();
  } catch (e) {
    console.error('Failed to write to audit_log:', e);
  }
};

// --- SHARED SYNC LOGIC ---
const runRssSync = async (env: Bindings) => {
  await logAudit(env.DB, 'CRON_RSS_SYNC', 'SUCCESS', 'CRON_RSS_SYNC_START');

  const { results } = await env.DB.prepare(
    'SELECT id, rss_feed_url FROM companies WHERE rss_feed_url IS NOT NULL'
  ).all<{ id: string; rss_feed_url: string }>();

  if (!results) {
    await logAudit(env.DB, 'CRON_RSS_SYNC', 'SUCCESS', 'No companies with RSS feeds to sync.');
    return { newJobsCount: 0 };
  }

  let totalNewJobs = 0;
  const parser = new XMLParser();

  for (const company of results) {
    try {
      const response = await fetch(company.rss_feed_url);
      if (!response.ok) {
        throw new Error(`Failed to fetch RSS feed: ${response.statusText}`);
      }
      const xmlText = await response.text();
      const feed = parser.parse(xmlText);

      const items = feed.rss?.channel?.item || feed.feed?.entry || [];
      const jobItems = Array.isArray(items) ? items : [items];

      if (jobItems.length === 0) continue;

      const jobInserts = env.DB.prepare(
        'INSERT INTO jobs (company_id, title, link, pub_date, description, raw_data) VALUES (?, ?, ?, ?, ?, ?)'
      );

      const batch = jobItems.map(item => {
        const title = item.title;
        const link = item.link?.href || item.link;
        const pub_date = item.pubDate || item.published || new Date().toISOString();
        const description = item.description || item.summary || '';

        return jobInserts.bind(
            company.id,
            title,
            link,
            new Date(pub_date).toISOString(),
            description,
            JSON.stringify(item)
        );
      });

      const batchResult = await env.DB.batch(batch);
      const successfulInserts = batchResult.filter(r => r.meta.changes > 0).length;
      totalNewJobs += successfulInserts;

    } catch (error) {
      await logAudit(env.DB, 'CRON_RSS_SYNC', 'FAILURE', `Failed to process feed for company ${company.id}: ${(error as Error).message}`);
    }
  }

  await logAudit(env.DB, 'CRON_RSS_SYNC', 'SUCCESS', `CRON_RSS_SYNC_COMPLETE. New jobs found: ${totalNewJobs}`);
  return { newJobsCount: totalNewJobs };
};

// --- API ENDPOINTS ---

// [POST] /api/companies - Create or Update a company
app.post('/api/companies', async (c) => {
  const body = await c.req.json();
  const { name, ...otherFields } = body;

  if (!name || typeof name !== 'string' || name.trim() === '') {
    return c.json({ error: 'Company name is required' }, 400);
  }

  const trimmedName = name.trim();

  try {
    await logAudit(c.env.DB, 'API_POST_COMPANY', 'SUCCESS', 'Request received', body);

    const existingCompany = await c.env.DB.prepare('SELECT * FROM companies WHERE LOWER(TRIM(name)) = ?')
      .bind(trimmedName.toLowerCase())
      .first<Company>();

    let company: Company;

    if (existingCompany) {
      // UPDATE
      const fieldsToUpdate = Object.entries(otherFields)
        .filter(([key, value]) => value !== '' && value !== null)
        .map(([key]) => `${key} = ?`);

      const values = Object.values(otherFields).filter(v => v !== '' && v !== null);

      if (fieldsToUpdate.length > 0) {
        fieldsToUpdate.push('updated_at = ?');
        values.push(new Date().toISOString());

        const stmt = c.env.DB.prepare(`UPDATE companies SET ${fieldsToUpdate.join(', ')} WHERE id = ?`)
          .bind(...values, existingCompany.id);

        await stmt.run();
      }

      company = (await c.env.DB.prepare('SELECT * FROM companies WHERE id = ?').bind(existingCompany.id).first())!;

    } else {
      // INSERT
      const id = crypto.randomUUID();
      const now = new Date().toISOString();

      const fields = ['id', 'name', 'created_at', 'updated_at'];
      const values = [id, trimmedName, now, now];
      const placeholders = ['?', '?', '?', '?'];

      for (const [key, value] of Object.entries(otherFields)) {
          if(value !== '' && value !== null) {
              fields.push(key);
              values.push(value as any);
              placeholders.push('?');
          }
      }

      const stmt = c.env.DB.prepare(
        `INSERT INTO companies (${fields.join(', ')}) VALUES (${placeholders.join(', ')}) RETURNING *`
      );

      company = (await stmt.bind(...values).first())!;
    }

    // Agentic Trigger
    if (!company.website_url || !company.careers_url || !company.rss_feed_url) {
      await c.env.AGENT_ENRICH_QUEUE.send({ company_id: company.id });
    }

    return c.json(company, existingCompany ? 200 : 201);

  } catch (e) {
    const error = e as Error;
    await logAudit(c.env.DB, 'API_POST_COMPANY', 'FAILURE', error.message, body);
    return c.json({ error: 'Database error', details: error.message }, 500);
  }
});

// [GET] /api/companies - List all companies
app.get('/api/companies', async (c) => {
    try {
        const { results } = await c.env.DB.prepare('SELECT * FROM companies').all<Company>();
        await logAudit(c.env.DB, 'API_GET_COMPANIES', 'SUCCESS', 'Fetched all companies');
        return c.json(results);
    } catch(e) {
        await logAudit(c.env.DB, 'API_GET_COMPANIES', 'FAILURE', (e as Error).message);
        return c.json({ error: 'Failed to fetch companies' }, 500);
    }
});

// [GET] /api/companies/:id - Get a single company
app.get('/api/companies/:id', async (c) => {
    const id = c.req.param('id');
    try {
        const company = await c.env.DB.prepare('SELECT * FROM companies WHERE id = ?').bind(id).first<Company>();
        if (!company) {
            return c.json({ error: 'Company not found' }, 404);
        }
        await logAudit(c.env.DB, 'API_GET_COMPANY', 'SUCCESS', `Fetched company ${id}`);
        return c.json(company);
    } catch(e) {
        await logAudit(c.env.DB, 'API_GET_COMPANY', 'FAILURE', (e as Error).message);
        return c.json({ error: 'Failed to fetch company' }, 500);
    }
});

// [GET] /api/jobs/:company_id - List jobs for a company
app.get('/api/jobs/:company_id', async (c) => {
    const company_id = c.req.param('company_id');
    try {
        const { results } = await c.env.DB.prepare('SELECT * FROM jobs WHERE company_id = ? ORDER BY pub_date DESC').bind(company_id).all<Job>();
        await logAudit(c.env.DB, 'API_GET_JOBS', 'SUCCESS', `Fetched jobs for company ${company_id}`);
        return c.json(results);
    } catch(e) {
        await logAudit(c.env.DB, 'API_GET_JOBS', 'FAILURE', (e as Error).message);
        return c.json({ error: 'Failed to fetch jobs' }, 500);
    }
});

// [GET] /api/health - Health check endpoint
app.get('/api/health', async (c) => {
    try {
        await c.env.DB.prepare('SELECT 1').run();
        return c.json({ status: 'ok' });
    } catch (e) {
        return c.json({ status: 'error', message: 'D1 database connection failed' }, 503);
    }
});

// [POST] /api/run-sync - Manually trigger RSS sync
app.post('/api/run-sync', async (c) => {
    try {
        c.executionCtx.waitUntil(runRssSync(c.env));
        await logAudit(c.env.DB, 'API_RUN_SYNC', 'SUCCESS', 'Manual RSS sync triggered');
        return c.json({ message: 'RSS sync triggered successfully' });
    } catch (e) {
        await logAudit(c.env.DB, 'API_RUN_SYNC', 'FAILURE', (e as Error).message);
        return c.json({ error: 'Failed to trigger RSS sync' }, 500);
    }
});


export default {
  // --- HTTP FETCH HANDLER ---
  async fetch(request: Request, env: Bindings, ctx: ExecutionContext) {
    return app.fetch(request, env, ctx);
  },

  // --- CRON TRIGGER HANDLER ---
  async scheduled(event: ScheduledEvent, env: Bindings, ctx: ExecutionContext) {
    ctx.waitUntil(runRssSync(env));
  },

  // --- QUEUE CONSUMER HANDLER ---
  async queue(batch: MessageBatch, env: Bindings, ctx: ExecutionContext) {
    for (const message of batch.messages) {
      const { company_id } = message.body as { company_id: string };
      if (!company_id) continue;

      await logAudit(env.DB, 'AGENT_ENRICH', 'SUCCESS', `AGENT_ENRICH_START for company ${company_id}`);

      try {
        let company = await env.DB.prepare('SELECT * FROM companies WHERE id = ?').bind(company_id).first<Company>();
        if (!company) throw new Error('Company not found');

        // 1. Find website_url
        if (!company.website_url) {
          const response = await env.AI.run('@cf/gpt-4o-mini', {
            prompt: `Based on the company name "${company.name}", what is the official corporate website URL? Please only return the URL and nothing else.`
          });
          const url = (response.response || '').trim();
          if (url.startsWith('http')) {
            await env.DB.prepare('UPDATE companies SET website_url = ? WHERE id = ?').bind(url, company.id).run();
            company.website_url = url;
          }
        }

        // 2. Find careers_url
        if (company.website_url && !company.careers_url) {
            const response = await env.BROWSER.fetch(company.website_url);
            const text = await response.text();

            const aiResponse = await env.AI.run('@cf/meta/llama-3-8b-instruct', {
                prompt: `Here is the HTML from ${company.website_url}. Find the URL for the careers or jobs page. Return only the full, absolute URL. HTML: ${text}`
            });
            let careersUrl = (aiResponse.response || '').trim();
            if (careersUrl.startsWith('/')) {
                careersUrl = new URL(careersUrl, company.website_url).href;
            }

            if (careersUrl.startsWith('http')) {
              await env.DB.prepare('UPDATE companies SET careers_url = ? WHERE id = ?').bind(careersUrl, company.id).run();
              company.careers_url = careersUrl;
            }
        }

        // 3. Find rss_feed_url
        if (company.careers_url && !company.rss_feed_url) {
            const response = await env.BROWSER.fetch(company.careers_url);
            const text = await response.text();

            const aiResponse = await env.AI.run('@cf/meta/llama-3-8b-instruct', {
                prompt: `Here is the HTML from a careers page. Find a URL for a job listings RSS or Atom feed. Look for <link> tags with type "application/rss+xml" or similar. Return only the full, absolute URL. HTML: ${text}`
            });

            let rssUrl = (aiResponse.response || '').trim();
            if (rssUrl.startsWith('/')) {
                rssUrl = new URL(rssUrl, company.careers_url).href;
            }

            if (rssUrl.startsWith('http')) {
              await env.DB.prepare('UPDATE companies SET rss_feed_url = ? WHERE id = ?').bind(rssUrl, company.id).run();
              company.rss_feed_url = rssUrl;
            }
        }

        await logAudit(env.DB, 'AGENT_ENRICH', 'SUCCESS', `AGENT_ENRICH_COMPLETE for company ${company_id}`);
        message.ack();

      } catch (error) {
        await logAudit(env.DB, 'AGENT_ENRICH', 'FAILURE', `Agent failed for company ${company_id}: ${(error as Error).message}`);
        // Optionally retry the message
        if (message.attempts < 3) {
            message.retry();
        } else {
            message.ack(); // Acknowledge to prevent infinite loops
        }
      }
    }
  },
};
