import React, { useCallback, useEffect, useRef, useState } from 'react';
import gsap from 'gsap';
import { useGSAP } from '@gsap/react';

gsap.registerPlugin(useGSAP);

const FALLBACK_PRODUCTS = [
  { product_id: 1001, category_code: 'electronics.smartphone', brand: 'samsung', average_price: 499.0, popularity_score: 1.0 },
  { product_id: 1002, category_code: 'electronics.smartphone', brand: 'apple', average_price: 799.0, popularity_score: 0.8 },
  { product_id: 1003, category_code: 'electronics.audio', brand: 'sony', average_price: 149.0, popularity_score: 0.6 },
  { product_id: 1004, category_code: 'electronics.audio', brand: 'bose', average_price: 299.0, popularity_score: 0.5 },
];

// P12.6: the persona list comes from GET /personas (config/demo_personas.json on the lake keyspace, user-1/2/3 on the
// fixture keyspace); this list is only used until that answer arrives or when the API is unreachable.
const DEFAULT_PERSONAS = [
  { user_id: '251924925', label: '251924925 · kitchen hob', favorite_category_key: 'appliances.kitchen.hob' },
  { user_id: 'anonymous', label: 'anonymous · Cold start', favorite_category_key: null },
];
const DEFAULT_CATEGORY = 'electronics.smartphone';

function favoriteCategoryOf(personas, uid) {
  return personas.find((persona) => persona.user_id === uid)?.favorite_category_key || DEFAULT_CATEGORY;
}

function generateSessionId() {
  return 'sess-' + Math.random().toString(36).substring(2, 10);
}

// REES46 products without a category_code (about a third) carry their key (cid:<id>) in category_key.
function categoryText(item) {
  return (item && (item.category_code || item.category_key)) || '';
}

function titleCase(value = '') {
  return value.replace(/\b\w/g, (letter) => letter.toUpperCase());
}

// P12.7 display names: one set of helpers for every card, the selector, the intent summary and the timeline. A raw
// cid:<id> key is never shown: it becomes "Unnamed category …<last 4 digits>" (same rule as GET /categories?all=true).
const UNNAMED_GROUP = 'Unnamed';

function readableSegment(segment) {
  const text = String(segment).replace(/[-_]/g, ' ').trim();
  return text.charAt(0).toUpperCase() + text.slice(1);
}

function readableCode(key, code) {
  if (code) return code;
  return key && !String(key).startsWith('cid:') ? String(key) : '';
}

function unnamedLabel(key) {
  const digits = String(key || '').replace(/^cid:/, '');
  return digits ? `Unnamed category …${digits.slice(-4)}` : 'Unnamed category';
}

// "furniture.living_room.sofa" -> "Furniture › Living room › Sofa"
function categoryPath(key, code) {
  const readable = readableCode(key, code);
  return readable ? readable.split('.').filter(Boolean).map(readableSegment).join(' › ') : unnamedLabel(key);
}

function categoryGroup(key, code) {
  const readable = readableCode(key, code);
  return readable ? readableSegment(readable.split('.')[0]) : UNNAMED_GROUP;
}

// last segment: "Sofa", "Living room"; for a cid: key the unnamed label
function categoryLeaf(key, code) {
  const readable = readableCode(key, code);
  return readable ? readableSegment(readable.split('.').filter(Boolean).pop() || readable) : unnamedLabel(key);
}

// "<Brand> <leaf> #<id>" ("Generic Sofa #17200570"); unnamed category: "<Brand> product #<id>" or "Product #<id>"
function productTitle(product) {
  const brand = product.brand ? titleCase(product.brand) : '';
  if (!readableCode(product.category_key, product.category_code)) {
    return brand ? `${brand} product #${product.product_id}` : `Product #${product.product_id}`;
  }
  return `${brand || 'Generic'} ${categoryLeaf(product.category_key, product.category_code)} #${product.product_id}`;
}

function productSubtitle(product) {
  return categoryPath(product.category_key, product.category_code);
}

function productInitials(product) {
  const readable = readableCode(product.category_key, product.category_code);
  if (readable) return categoryLeaf(product.category_key, product.category_code).slice(0, 2);
  return product.brand ? titleCase(product.brand).slice(0, 2) : '#';
}

// selector entries: labels from the same helper, A-Z by group and label, the unnamed group last
function selectorEntries(categories) {
  return categories
    .map((category) => ({
      ...category,
      label: categoryPath(category.category_key, category.category_code),
      group: categoryGroup(category.category_key, category.category_code),
    }))
    .sort((a, b) => (a.group === UNNAMED_GROUP) - (b.group === UNNAMED_GROUP)
      || a.group.localeCompare(b.group, 'en', { sensitivity: 'base' })
      || a.label.localeCompare(b.label, 'en', { sensitivity: 'base' })
      || a.category_key.localeCompare(b.category_key));
}

function reasonLabel(reason = '') {
  return reason.replace(/_/g, ' ') || 'ranked candidate';
}

function getReasonClass(reason) {
  if (reason === 'session_intent' || reason === 'session_category_popular') return 'adaptive';
  if (reason === 'long_term_preference') return 'als';
  return 'popular';
}

const POLL_INTERVAL_MS = 1000;
const POLL_MAX_MS = 15000;

const ROUTE_LABELS = {
  known_user: 'Known user',
  session_only: 'Session-only route',
  global_popular: 'Cold-start fallback',
};

const COMPONENT_ROWS = [
  { key: 'als', label: 'Long-term preference', dot: 'als' },
  { key: 'session_intent', label: 'Session intent', dot: 'adaptive' },
  { key: 'popularity', label: 'Popularity', dot: 'popular' },
  { key: 'brand', label: 'Brand affinity', dot: 'brand' },
];

function latencyMessage(latency) {
  if (latency.phase === 'waiting') return 'waiting for stream';
  if (latency.phase === 'updated') return `updated in ${latency.seconds.toFixed(1)} s`;
  if (latency.phase === 'timeout') return 'stream not updated after 15 s';
  return '';
}

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

function StatusPill({ status, children }) {
  return <span className={`status-pill ${status}`}>{children}</span>;
}

function DemoHeader({ health }) {
  return (
    <header className="hero-header" data-hero>
      <div className="hero-copy">
        <div className="eyebrow"><span className="eyebrow-dot" /> Live recommendation lab</div>
        <h1>Adaptive recommendations, live.</h1>
        <p>Watch long-term preference and current session intent work together in real time.</p>
      </div>
      <div className="service-health">
        <span className={`health-orb ${health.status}`} />
        <div>
          <span className="health-label">Serving status</span>
          <strong>{health.status === 'healthy' ? 'Healthy' : titleCase(health.status)}</strong>
        </div>
      </div>
    </header>
  );
}

function SessionControls({ personas, userId, setUserId, sessionId, setSessionId, onNewSession, onRefresh }) {
  return (
    <section className="session-bar" data-controls>
      <div className="session-context">
        <span className="section-kicker">Live session</span>
        <span className="session-id">{sessionId}</span>
      </div>
      <div className="control-field">
        <label htmlFor="user-select">Persona</label>
        <select id="user-select" value={userId} onChange={(event) => setUserId(event.target.value)}>
          {personas.map((persona) => (
            <option key={persona.user_id} value={persona.user_id}>{persona.label}</option>
          ))}
        </select>
      </div>
      <div className="control-field session-input-field">
        <label htmlFor="session-input">Session ID</label>
        <input id="session-input" type="text" value={sessionId} onChange={(event) => setSessionId(event.target.value)} />
      </div>
      <button className="button-secondary" onClick={onNewSession} title="Start fresh session">
        New session
      </button>
      <button className="button-primary control-refresh" onClick={onRefresh}>
        Refresh shelf <span aria-hidden="true">↗</span>
      </button>
    </section>
  );
}

function IntentSummary({ shares, latency, eventCount, configVersion }) {
  const hasIntent = shares.length > 0;
  const message = latencyMessage(latency);

  return (
    <section className={`intent-summary ${hasIntent ? 'has-intent' : ''}`} data-intent-summary>
      <div className="intent-heading">
        <div>
          <span className="section-kicker">Current session intent</span>
          <h2>{hasIntent ? `Exploring ${categoryLeaf(shares[0].category_key)}` : 'No active intent yet'}</h2>
        </div>
        <div className="intent-count"><strong>{eventCount}</strong><span>events<br />this session</span></div>
      </div>
      {hasIntent ? (
        <div className="share-list" aria-label="Session intent shares from the stream">
          {shares.slice(0, 4).map((share) => (
            <div key={share.category_key} className="share-row">
              <span title={categoryPath(share.category_key)}>{categoryLeaf(share.category_key)}</span>
              <strong>{Math.round(share.share * 100)}%</strong>
              <span className="intent-meter"><i className="intent-meter-fill" style={{ width: `${Math.round(share.share * 100)}%` }} /></span>
            </div>
          ))}
        </div>
      ) : (
        <div className="intent-meter" aria-label="No session intent"><span className="intent-meter-fill" style={{ width: '0%' }} /></div>
      )}
      <div className="intent-footer">
        <span className={`latency-state ${latency.phase}`} data-latency={latency.phase}>{message || (hasIntent ? 'Stream signal detected' : 'Interact with a product to create a signal')}</span>
        <span className="intent-source">{configVersion ? `ranking config ${configVersion}` : 'Waiting for first event'}</span>
      </div>
    </section>
  );
}

function WhyThisChanged({ top }) {
  const components = top?.score_components || null;
  return (
    <div className="why-changed">
      <div>
        <span className="section-kicker">Ranking recipe</span>
        <h3>Why this changed</h3>
      </div>
      {components ? (
        <div className="recipe-bars" aria-label="Normalized score components of the top recommendation">
          {COMPONENT_ROWS.map((row) => {
            const value = Math.round(Number(components[row.key] || 0) * 100);
            return (
              <div key={row.key} className="recipe-row"><span><i className={`recipe-dot ${row.dot}`} /> {row.label}</span><strong>{value}%</strong><span className="recipe-bar"><i style={{ width: `${value}%` }} /></span></div>
            );
          })}
        </div>
      ) : (
        <div className="recipe-bars"><span className="panel-intro">Score components of the top item appear with the first shelf.</span></div>
      )}
    </div>
  );
}

function RecommendationShelf({ recommendations, loading, route, changedRecIds, error }) {
  return (
    <section className="panel recommendation-panel" data-recommendations>
      <div className="panel-heading">
        <div>
          <span className="section-kicker">Adaptive output</span>
          <h2>Recommended for you</h2>
        </div>
        {route && <StatusPill status={route === 'known_user' ? 'ok' : 'warning'}>{ROUTE_LABELS[route] || route}</StatusPill>}
      </div>
      <p className="panel-intro">The shelf combines a durable user profile with what is happening right now.</p>

      <WhyThisChanged top={recommendations[0]} />

      {error && <div className="inline-state error-state"><strong>Recommendation service unavailable.</strong><span>{error}</span></div>}
      {loading ? (
        <div className="inline-state loading-state"><span className="loading-orb" /><span>Re-ranking the shelf from the latest session signal…</span></div>
      ) : recommendations.length === 0 ? (error ? null : (
        <div className="inline-state empty-state"><strong>No recommendations yet.</strong><span>Choose a persona or interact with a product to start the demo.</span></div>
      )) : (
        <div className="recommendations-list">
          {recommendations.map((rec) => {
            const reasonClass = getReasonClass(rec.reason);
            const score = Number(rec.score || 0);
            return (
              <article key={rec.product_id} className={`recommendation-card ${reasonClass} ${changedRecIds.includes(rec.product_id) ? 'is-changed' : ''}`}>
                <div className="rec-rank">0{rec.rank || 1}</div>
                <div className="rec-main">
                  <div className="rec-topline">
                    <span className="rec-brand">{titleCase(rec.brand || 'Generic')}</span>
                    <span className={`reason-tag ${reasonClass}`}>{reasonLabel(rec.reason)}</span>
                  </div>
                  <h3>{productTitle(rec)}</h3>
                  <div className="rec-meta"><span>{productSubtitle(rec)}</span><span>·</span><span>${Number(rec.price || 0).toFixed(2)}</span></div>
                  <div className="score-line"><span>Match score</span><strong>{score.toFixed(3)}</strong><span className="score-track"><i style={{ width: `${Math.min(100, score * 100)}%` }} /></span></div>
                </div>
                {changedRecIds.includes(rec.product_id) && <span className="changed-label">Updated</span>}
              </article>
            );
          })}
        </div>
      )}
    </section>
  );
}

// P12.7: one searchable drop-down with every category (GET /categories?all=true), grouped by top-level group, A-Z,
// the unnamed categories last. Type to filter; arrows + Enter or a click select; Escape or a click outside closes.
function CategorySelector({ categories, selected, onSelect }) {
  const [open, setOpen] = useState(false);
  const [query, setQuery] = useState('');
  const [active, setActive] = useState(0);
  const boxRef = useRef(null);
  const inputRef = useRef(null);
  const listRef = useRef(null);
  const current = categories.find((category) => category.category_key === selected);
  const currentLabel = selected ? categoryPath(selected) : 'Choose a category';
  const needle = query.trim().toLowerCase();
  const filtered = needle
    ? categories.filter((category) => category.label.toLowerCase().includes(needle) || category.category_key.toLowerCase().includes(needle))
    : categories;
  const indexOf = new Map(filtered.map((category, index) => [category.category_key, index]));
  const groups = [];
  for (const category of filtered) {
    const last = groups[groups.length - 1];
    if (last && last.name === category.group) last.items.push(category);
    else groups.push({ name: category.group, items: [category] });
  }

  const openMenu = () => {
    setQuery('');
    setActive(Math.max(0, categories.findIndex((category) => category.category_key === selected)));
    setOpen(true);
  };
  const choose = (key) => {
    setOpen(false);
    if (key) onSelect(key);
  };

  useEffect(() => {
    if (!open) return undefined;
    inputRef.current?.focus();
    const onDown = (event) => { if (boxRef.current && !boxRef.current.contains(event.target)) setOpen(false); };
    document.addEventListener('mousedown', onDown);
    return () => document.removeEventListener('mousedown', onDown);
  }, [open]);

  useEffect(() => {
    if (open) listRef.current?.querySelector('[data-active="true"]')?.scrollIntoView({ block: 'nearest' });
  }, [open, active, query]);

  const onKeyDown = (event) => {
    if (event.key === 'ArrowDown') { event.preventDefault(); setActive((index) => Math.min(filtered.length - 1, index + 1)); }
    else if (event.key === 'ArrowUp') { event.preventDefault(); setActive((index) => Math.max(0, index - 1)); }
    else if (event.key === 'Enter') { event.preventDefault(); choose(filtered[Math.min(active, filtered.length - 1)]?.category_key); }
    else if (event.key === 'Escape') { event.preventDefault(); setOpen(false); }
  };

  return (
    <div className="category-select" ref={boxRef} data-category-selector>
      <span className="category-select-caption">Category</span>
      <button id="category-select-trigger" type="button" className="category-select-trigger" aria-haspopup="listbox"
        aria-expanded={open} data-selected-category={selected || ''} title={selected || ''} onClick={() => (open ? setOpen(false) : openMenu())}>
        <span className="category-select-value">{currentLabel}</span>
        <span className="category-select-meta">{current ? `${current.product_count} products` : `${categories.length || '…'} categories`}</span>
        <span className="category-select-caret" aria-hidden="true">▾</span>
      </button>
      {open && (
        <div className="category-select-popover">
          <input ref={inputRef} type="search" className="category-select-search" data-category-search
            placeholder={`Type to filter ${categories.length} categories`} value={query} aria-controls="category-listbox"
            onChange={(event) => { setQuery(event.target.value); setActive(0); }} onKeyDown={onKeyDown} />
          <div id="category-listbox" role="listbox" aria-label="Product categories" className="category-select-list" ref={listRef}>
            {groups.map((group) => (
              <div key={group.name} role="group" aria-label={group.name}>
                <div className="category-select-group"><span>{group.name}</span><span>{group.items.length}</span></div>
                {group.items.map((category) => {
                  const index = indexOf.get(category.category_key);
                  return (
                    <button key={category.category_key} type="button" role="option" aria-selected={category.category_key === selected}
                      data-category={category.category_key} data-active={index === active ? 'true' : 'false'} title={category.category_key}
                      className={`category-select-option ${category.category_key === selected ? 'is-selected' : ''} ${index === active ? 'is-active' : ''}`}
                      onMouseEnter={() => setActive(index)} onClick={() => choose(category.category_key)}>
                      <span>{category.label}</span><small>{category.product_count}</small>
                    </button>
                  );
                })}
              </div>
            ))}
            {filtered.length === 0 && (
              <div className="category-select-empty">{categories.length ? `No category matches "${query}"` : 'Categories unavailable (API offline)'}</div>
            )}
          </div>
          <div className="category-select-foot">{filtered.length} of {categories.length} categories · A–Z by group, unnamed last · number = products</div>
        </div>
      )}
    </div>
  );
}

function CatalogPanel({ products, onEvent, onScenario, busy, categories, selectedCategory, onSelectCategory }) {
  return (
    <section className="panel catalog-panel" data-catalog>
      <div className="panel-heading panel-heading-stack">
        <div>
          <span className="section-kicker">Try the system</span>
          <h2>Explore products</h2>
        </div>
        <p className="panel-intro">Every explicit interaction becomes a live event and can shift the shelf.</p>
      </div>
      <div className="scenario-actions">
        <button className="scenario-button" onClick={() => onScenario('smartphone')} disabled={busy}><span>⌁</span> Explore smartphones</button>
        <button className="scenario-button" onClick={() => onScenario('audio')} disabled={busy}><span>◌</span> Explore audio</button>
      </div>
      <CategorySelector categories={categories} selected={selectedCategory} onSelect={onSelectCategory} />
      <div className="product-grid">
        {products.map((product) => (
          <article key={product.product_id} className="product-card">
            <div className="product-visual" aria-hidden="true"><span>{productInitials(product)}</span></div>
            <div className="product-info">
              <span className="product-brand">{titleCase(product.brand || 'Generic')}</span>
              <h3>{productTitle(product)}</h3>
              <span className="product-category">{productSubtitle(product)}</span>
            </div>
            <div className="product-footer">
              <strong>${Number(product.average_price || 99.99).toFixed(2)}</strong>
              <div className="card-actions">
                <button onClick={() => onEvent('view', product)} disabled={busy}>View</button>
                <button className="button-primary" onClick={() => onEvent('cart', product)} disabled={busy}>Add to cart</button>
              </div>
            </div>
          </article>
        ))}
      </div>
    </section>
  );
}

function ActivityTimeline({ events, status }) {
  return (
    <section className="activity-panel" data-activity>
      <div className="panel-heading">
        <div>
          <span className="section-kicker">Evidence trail</span>
          <h2>Live session timeline</h2>
        </div>
        <span className="event-counter">{events.length} events emitted</span>
      </div>
      {status && <div className={`event-status ${status.type}`}><span className="status-pulse" />{status.message}</div>}
      {events.length === 0 ? (
        <div className="timeline-empty">Your live event trail will appear here as you explore.</div>
      ) : (
        <div className="timeline-list">
          {events.map((event, index) => (
            <div key={event.id} className={`timeline-item ${index === 0 ? 'is-new' : ''}`}>
              <span className={`timeline-icon ${event.eventType}`}>{event.eventType === 'cart' ? '+' : '↗'}</span>
              <div className="timeline-copy"><strong>{titleCase(event.eventType)}</strong><span>{titleCase(event.brand || 'Generic')} · {event.category}</span></div>
              <div className="timeline-meta"><span className={`event-result ${event.status.includes('Accepted') ? 'accepted' : 'failed'}`}>{event.status}</span><time>{event.time}</time></div>
            </div>
          ))}
        </div>
      )}
    </section>
  );
}

export default function App() {
  const [personas, setPersonas] = useState(DEFAULT_PERSONAS);
  const [userId, setUserId] = useState(DEFAULT_PERSONAS[0].user_id);
  const [categories, setCategories] = useState([]);
  const [selectedCategory, setSelectedCategory] = useState(DEFAULT_PERSONAS[0].favorite_category_key);
  const [sessionId, setSessionId] = useState(generateSessionId());
  const [products, setProducts] = useState(FALLBACK_PRODUCTS);
  const [recommendations, setRecommendations] = useState([]);
  const [changedRecIds, setChangedRecIds] = useState([]);
  const [route, setRoute] = useState('');
  const [intentShares, setIntentShares] = useState([]);
  const [configVersion, setConfigVersion] = useState('');
  const [latency, setLatency] = useState({ phase: 'idle', seconds: 0 });
  const [eventsLog, setEventsLog] = useState([]);
  const [health, setHealth] = useState({ status: 'checking', storage: 'Connecting...' });
  const healthRef = useRef('checking');
  const [loadingRecs, setLoadingRecs] = useState(false);
  const [recommendationError, setRecommendationError] = useState('');
  const [eventStatus, setEventStatus] = useState(null);
  const rootRef = useRef(null);
  const recommendationsRef = useRef([]);
  const pollToken = useRef(0);

  useGSAP(() => {
    const intro = gsap.timeline({ defaults: { duration: 0.55, ease: 'power2.out' } });
    intro.from('[data-hero]', { autoAlpha: 0, y: 18 })
      .from('[data-controls]', { autoAlpha: 0, y: 14 }, '-=0.28')
      .from('[data-intent-summary]', { autoAlpha: 0, y: 14 }, '-=0.28')
      .from('[data-recommendations], [data-catalog], [data-activity]', { autoAlpha: 0, y: 14, stagger: 0.08 }, '-=0.24');

    const media = gsap.matchMedia();
    media.add('(prefers-reduced-motion: reduce)', () => {
      intro.progress(1).pause();
    });
    return () => media.revert();
  }, { scope: rootRef });

  useGSAP(() => {
    gsap.from('.timeline-item.is-new', { autoAlpha: 0, x: -16, duration: 0.35, ease: 'power2.out' });
    gsap.from('.recommendation-card.is-changed', { autoAlpha: 0, y: 10, duration: 0.45, stagger: 0.07, ease: 'power2.out' });
    gsap.fromTo('.intent-meter-fill', { scaleX: 0.85 }, { scaleX: 1, duration: 0.55, transformOrigin: 'left center', ease: 'power2.out' });
  }, { scope: rootRef, dependencies: [eventsLog.length, changedRecIds.join(','), loadingRecs], revertOnUpdate: true });

  const checkHealth = useCallback(async () => {
    try {
      const res = await fetch('/health', { signal: AbortSignal.timeout(5000) });
      if (res.ok) {
        const data = await res.json();
        healthRef.current = 'healthy';
        setHealth({ status: 'healthy', storage: data.storage || 'Cassandra & API Online' });
      } else {
        healthRef.current = 'warning';
        setHealth({ status: 'warning', storage: 'API reporting degraded storage' });
      }
    } catch {
      healthRef.current = 'warning';
      setHealth({ status: 'warning', storage: 'API offline or unreachable' });
    }
  }, []);

  // Products of one category (category_popularity, by rank); without a key, or when the category is empty, the
  // globally most popular products. Returns the list that was shown (or null when the API failed).
  const fetchProducts = useCallback(async (categoryKey) => {
    const urls = categoryKey ? [`/products?category_key=${encodeURIComponent(categoryKey)}&limit=20`, '/products?limit=20'] : ['/products?limit=20'];
    for (const url of urls) {
      try {
        const res = await fetch(url, { signal: AbortSignal.timeout(8000) });
        if (!res.ok) continue;
        const data = await res.json();
        if (data.products && data.products.length > 0) {
          setProducts(data.products);
          return data.products;
        }
      } catch (error) {
        console.warn(`Failed to fetch ${url}, keeping the current items`, error);
      }
    }
    return null;
  }, []);

  const loadCatalogMeta = useCallback(async () => {
    try {
      const res = await fetch('/personas', { signal: AbortSignal.timeout(8000) });
      if (res.ok) {
        const data = await res.json();
        if (data.personas && data.personas.length > 0) {
          setPersonas(data.personas);
          setUserId((current) => (data.personas.some((persona) => persona.user_id === current) ? current : data.personas[0].user_id));
        }
      }
    } catch (error) {
      console.warn('Failed to fetch /personas, keeping the default list', error);
    }
    // P12.7: every category for the selector; an older API without ?all=true answers with its top list instead
    for (const url of ['/categories?all=true', '/categories?limit=50']) {
      try {
        const res = await fetch(url, { signal: AbortSignal.timeout(15000) });
        if (!res.ok) continue;
        const data = await res.json();
        setCategories(selectorEntries(data.categories || []));
        return;
      } catch (error) {
        console.warn(`Failed to fetch ${url}`, error);
      }
    }
  }, []);

  const fetchRecommendations = useCallback(async (uid, sid, { silent = false } = {}) => {
    if (!silent) setLoadingRecs(true);
    setRecommendationError('');
    try {
      const query = sid ? `?user_session=${encodeURIComponent(sid)}&limit=5` : '?limit=5';
      // P12/R5: a killed API can leave the request hanging; give up after 8 s so the shelf shows the error state instead of loading forever
      const res = await fetch(`/recommendations/${encodeURIComponent(uid)}${query}`, { signal: AbortSignal.timeout(8000) });
      if (!res.ok) {
        setRecommendations([]);
        setRecommendationError(`Request returned ${res.status}.`);
        checkHealth();  // the header follows the shelf instead of waiting for the 30 s poll
        return null;
      }
      const data = await res.json();
      const nextRecommendations = data.recommendations || [];
      const previousIds = new Set(recommendationsRef.current.map((recommendation) => recommendation.product_id));
      recommendationsRef.current = nextRecommendations;
      setChangedRecIds(nextRecommendations.filter((recommendation) => !previousIds.has(recommendation.product_id)).map((recommendation) => recommendation.product_id));
      setRecommendations(nextRecommendations);
      setRoute(data.route || '');
      setConfigVersion(data.config_version || '');
      setIntentShares(Object.entries(data.intent_shares || {}).map(([category_key, share]) => ({ category_key, share })));
      if (healthRef.current !== 'healthy') checkHealth();  // recovered: refresh the header now
      return data;
    } catch {
      setRecommendations([]);
      setRecommendationError('Check that the API and serving layer are running.');
      checkHealth();
      return null;
    } finally {
      if (!silent) setLoadingRecs(false);
    }
  }, [checkHealth]);

  // After an accepted event: poll the shelf every second (max 15 s) until the stream has written intent newer
  // than the event's server ingest_time. Latency is click -> rendered update, measured with performance.now().
  const trackIntentUpdate = async (ingestIso, clickPerf, uid, sid) => {
    const token = ++pollToken.current;
    const since = Date.parse(ingestIso);
    setLatency({ phase: 'waiting', seconds: 0 });
    while (performance.now() - clickPerf < POLL_MAX_MS) {
      const data = await fetchRecommendations(uid, sid, { silent: true });
      if (token !== pollToken.current) return;
      const updated = data?.intent_updated_at ? Date.parse(data.intent_updated_at) : NaN;
      if (updated > since) {
        requestAnimationFrame(() => {
          if (token !== pollToken.current) return;
          const seconds = (performance.now() - clickPerf) / 1000;
          console.info(`[latency] click -> rendered intent update: ${seconds.toFixed(2)} s`);
          setLatency({ phase: 'updated', seconds });
          setEventStatus({ type: 'accepted', message: `Stream updated the session intent ${seconds.toFixed(1)} s after the click` });
        });
        return;
      }
      await sleep(POLL_INTERVAL_MS);
      if (token !== pollToken.current) return;
    }
    console.info('[latency] stream not updated after 15 s');
    setLatency({ phase: 'timeout', seconds: POLL_MAX_MS / 1000 });
  };

  useEffect(() => {
    checkHealth();
    loadCatalogMeta();
    const timer = setInterval(checkHealth, 30000);
    return () => clearInterval(timer);
  }, [checkHealth, loadCatalogMeta]);

  // default selection = the selected persona's favourite category (otherwise smartphones); reset on persona change
  // and on "New session" (P12.6-N1)
  useEffect(() => {
    setSelectedCategory(favoriteCategoryOf(personas, userId));
  }, [personas, userId]);

  const startNewSession = () => {
    setSessionId(generateSessionId());
    setSelectedCategory(favoriteCategoryOf(personas, userId));
  };

  useEffect(() => {
    fetchProducts(selectedCategory);
  }, [selectedCategory, fetchProducts]);

  useEffect(() => {
    pollToken.current += 1;
    setLatency({ phase: 'idle', seconds: 0 });
    setEventsLog([]);
    setEventStatus(null);
    fetchRecommendations(userId, sessionId);
  }, [userId, sessionId, fetchRecommendations]);

  const emitEvent = async (eventType, product) => {
    const clickPerf = performance.now();
    const eventId = globalThis.crypto?.randomUUID ? globalThis.crypto.randomUUID() : `evt-${Date.now()}`;
    const nowIso = new Date().toISOString();
    const payload = {
      schema_version: 1,
      event_id: eventId,
      event_time: nowIso,
      event_type: eventType,
      product_id: product.product_id,
      category_id: String(product.category_key || '').startsWith('cid:') ? Number(product.category_key.slice(4)) : 2053013555631882655,
      category_code: product.category_code || undefined,  // null stays missing: the stream falls back to cid:<category_id> (D-05)
      brand: product.brand || 'unknown',
      price: product.average_price || 100.0,
      user_id: userId,
      user_session: sessionId,
      event_source: 'browser',
    };

    let statusLabel = 'Sent';
    let statusType = 'failed';
    let serverIngest = null;
    try {
      const res = await fetch('/events', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(payload),
      });
      const body = await res.json().catch(() => ({}));
      statusLabel = res.ok ? '202 Accepted' : `${res.status} ${body.code || 'Error'}`;
      statusType = res.ok ? 'accepted' : 'failed';
      serverIngest = res.ok ? body.ingest_time : null;
    } catch {
      statusLabel = 'Network Failed';
    }

    setEventStatus({
      type: statusType,
      message: statusType === 'accepted' ? `${titleCase(eventType)} accepted by Kafka · waiting for the stream to update the intent` : `${titleCase(eventType)} failed (${statusLabel}) · recommendation shelf not updated`,
    });
    setEventsLog((previous) => [{
      id: eventId,
      eventType,
      productId: product.product_id,
      category: categoryLeaf(product.category_key, product.category_code),
      brand: product.brand,
      time: new Date().toLocaleTimeString(),
      status: statusLabel,
    }, ...previous.slice(0, 19)]);

    // background: later clicks supersede this poll (pollToken), so a burst of clicks is not serialized
    if (statusType === 'accepted' && serverIngest) trackIntentUpdate(serverIngest, clickPerf, userId, sessionId).catch(() => {});
  };

  // Scenario buttons: use the shown grid when it has the category; otherwise set the selector to the matching category
  // (the key containing the keyword with the most October events) and click its first product.
  const simulateInterest = async (categoryKeyword) => {
    let pool = products;
    if (!pool.some((product) => categoryText(product).includes(categoryKeyword))) {
      const category = categories.filter((candidate) => candidate.category_key.includes(categoryKeyword))
        .sort((a, b) => (b.event_count || 0) - (a.event_count || 0))[0];
      const loaded = category ? await fetchProducts(category.category_key) : null;
      if (category && loaded) {
        setSelectedCategory(category.category_key);
        pool = loaded;
      }
    }
    const matched = pool.filter((product) => categoryText(product).includes(categoryKeyword));
    const target = matched.length > 0 ? matched[0] : pool[0];
    if (!target) return;
    await emitEvent('view', target);
    await emitEvent('view', target);
    await emitEvent('cart', target);
  };

  return (
    <main className="app-shell" ref={rootRef}>
      <div className="container">
        <DemoHeader health={health} />
        <SessionControls personas={personas} userId={userId} setUserId={setUserId} sessionId={sessionId} setSessionId={setSessionId} onNewSession={startNewSession} onRefresh={() => fetchRecommendations(userId, sessionId)} />
        <IntentSummary shares={intentShares} latency={latency} eventCount={eventsLog.length} configVersion={configVersion} />

        <div className="main-layout">
          <RecommendationShelf recommendations={recommendations} loading={loadingRecs} route={route} changedRecIds={changedRecIds} error={recommendationError} />
          <CatalogPanel products={products} onEvent={emitEvent} onScenario={simulateInterest} busy={loadingRecs}
            categories={categories} selectedCategory={selectedCategory} onSelectCategory={setSelectedCategory} />
        </div>

        <ActivityTimeline events={eventsLog} status={eventStatus} />
        <footer className="system-footnote"><span className="footnote-line" />Live browser events feed the session-aware ranking path. Product IDs remain the shared join key.</footer>
      </div>
    </main>
  );
}
