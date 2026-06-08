import { database, firestore as firestoreTrigger } from 'firebase-functions/v1';
import * as logger from 'firebase-functions/logger';
import { firestore, admin } from './firebase';
import { GeoPoint, Timestamp } from 'firebase-admin/firestore';
import axios from 'axios';

// ─────────────────────────────────────────────────────────────
// WSE — Realtime DB Trigger
// ─────────────────────────────────────────────────────────────

// Max characters allowed in a search query
const MAX_QUERY_LENGTH = 500; // increased from 200 — create event queries can be long

// Max chat history turns kept in RTDB (each turn = 1 user + 1 assistant message)
const MAX_HISTORY_TURNS = 12; // 6 exchanges = 12 entries

export const onWseQueryWritten = database
  .ref('/wse/{profileId}/query')
  .onWrite(async (change: any, context: any) => {
    const profileId = context.params.profileId;
    const queryData = change.after.val();

    // ── clearSession signal from Flutter (query node deleted) ──────────────
    // Flutter calls clearSession() when the WSE screen closes.
    // Clear RTDB draft + history so the next open starts completely fresh.
    if (!queryData || !queryData.text) {
      try {
        await Promise.all([
          admin.database().ref(`/wse/${profileId}/draft`).remove(),
          admin.database().ref(`/wse/${profileId}/history`).remove(),
        ]);
        logger.info('WSE: clearSession — RTDB draft + history cleared', { profileId });
      } catch (resetErr: any) {
        logger.warn('WSE: clearSession RTDB cleanup failed (non-fatal)', { profileId, err: resetErr?.message });
      }
      return null;
    }

    // ── Input validation ───────────────────────────────────
    const rawText: string = String(queryData.text).trim();

    // Ignore empty or overly long queries (protects against abuse)
    if (!rawText || rawText.length > MAX_QUERY_LENGTH) {
      logger.warn('WSE: query rejected', { profileId, length: rawText.length });
      return null;
    }

    const queryText = rawText;
    const suggestionsRef = admin
      .database()
      .ref(`/wse/${profileId}/suggestions`);

    // ── Debounce: ignore if already processing (with stuck detection) ──
    const currentSnap = await suggestionsRef.once('value');
    const current = currentSnap.val();
    const isStuckProcessing =
      current?.status === 'processing' &&
      (Date.now() - (current?.updatedAt || 0)) > 15000; // older than 15s = deadlock

    if (current?.status === 'processing' && !isStuckProcessing) {
      logger.info('WSE: already processing, skipping duplicate trigger', { profileId });
      return null;
    }

    // ── Hard watchdog: force-write an error if function is about to time out ──
    const watchdogTimer = setTimeout(async () => {
      try {
        logger.error('WSE: watchdog triggered — function exceeded 30s', { profileId });
        await suggestionsRef.set({
          status:      'error',
          eventIds:    null,
          userIds:     null,
          botResponse: 'Request took too long. Please try again!',
          updatedAt:   Date.now(),
        });
      } catch (_) { /* best effort */ }
    }, 30000);

    try {
      // Signal to Flutter that processing has started
      await suggestionsRef.set({
        status:      'processing',
        eventIds:    'none',   // RTDB drops empty arrays — use 'none' as placeholder
        userIds:     'none',
        botResponse: '',
        updatedAt:   Date.now(),
      });

      // ── Extract keywords from natural language query ──────
      const queryLower = queryText.toLowerCase();

      // ── Detect "posted by X" / "by X" / "from X" creator intent ──
      const creatorMatch = queryLower.match(
        /(?:posted\s+by|created\s+by|events?\s+by|from)\s+([a-z0-9_]+)/
      );
      const creatorName = creatorMatch ? creatorMatch[1] : null;

      const stopWords = new Set([
        // generic verbs / filler
        'give', 'find', 'show', 'near', 'the', 'and', 'for',
        'some', 'me', 'can', 'you', 'please', 'want', 'need',
        'are', 'there', 'any', 'what', 'where', 'how', 'get',
        'look', 'search', 'help', 'with', 'that', 'this', 'have',
        'from', 'not', 'but', 'also', 'about', 'like', 'around',
        // short common words that cause false matches
        'all', 'its', 'yes', 'hey', 'now', 'too', 'who', 'why',
        'was', 'did', 'has', 'had', 'let', 'got', 'our', 'out',
        // event-related words that match everything
        'event', 'events', 'happening', 'upcoming', 'latest',
        // creator-query words (already handled above)
        'posted', 'created', 'by',
        // create-intent words — prevent matching event names
        'create', 'make', 'plan', 'start', 'begin', 'join', 'want',
        'will', 'last', 'half', 'hold', 'call', 'named', 'name',
      ]);

      const keywords = queryLower
        .replace(/[^a-z0-9\s]/g, '')
        .split(' ')
        .filter(w => w.length > 3)          // min 4 chars
        .filter(w => !stopWords.has(w));

      // Fallback to full query if no keywords extracted
      const searchTerms = keywords.length > 0 ? keywords : [queryLower];

      // ── Local intent pre-checks (social / suggestion / itinerary) ───────────
      // These are handled entirely without AI — they bypass the AI intent logic.
      // ORDER MATTERS: suggestion must be checked first to avoid false social match.

      // 1. Suggestion (highest priority)
      const isSuggestionQuery = detectSuggestionQuery(queryText);

      // 2. Social connection — skip if already matched as suggestion
      const { type: socialQueryType, targetName: socialTargetName } = detectSocialQueryType(queryText);
      const isSocialQuery = socialQueryType !== null && !isSuggestionQuery;

      // 3. Itinerary / planning
      const isItinerary = isItineraryQuery(queryText);

      const AI_BASE_URL = process.env.AI_BASE_URL || '';
      if (!AI_BASE_URL) {
        logger.error('WSE: AI_BASE_URL is not set in environment');
      }

      // ── Conversation ID management ────────────────────────────────────────
      // The AI server keeps its own memory per user_id. To prevent old context
      // (ghost drafts, abandoned create-event flows, previous search topics)
      // from bleeding into new queries, we use a per-conversation compound ID:
      //   aiUserId = profileId + "_" + conversationId
      // ── RTDB refs ─────────────────────────────────────────────────────────
      const historyRef = admin.database().ref(`/wse/${profileId}/history`);

      // Helper: wipes RTDB chat history.
      // Called whenever the topic changes so stale turns are never sent to AI.
      const clearHistory = async (): Promise<void> => {
        await historyRef.remove();
        logger.info('WSE: history cleared', { profileId });
      };

      // Actual value is set during the profile read below.
      let userDisplayName: string = 'User'; // safe fallback — never expose raw profile ID to AI as a name

      // ── User registration deferred — real name resolved below from profile read ──

      // ── Read chat history + pending draft from RTDB ──────────────────────────
      // Note: historyRef is already declared above in the session-management block.
      const draftRef   = admin.database().ref(`/wse/${profileId}/draft`);
      const [historySnap, draftSnap] = await Promise.all([
        historyRef.once('value'),
        draftRef.once('value'),
      ]);
      let chatHistory: { role: string; content: string }[] = historySnap.val() || [];
      const pendingDraft = draftSnap.val() as Record<string, any> | null;

      // ── Draft confirmation / cancellation (early exit — no AI call needed) ─────
      if (pendingDraft) {
        const isConfirmation = /\b(yes|yep|yeah|confirm|go\s+ahead|create\s+it|do\s+it|sure|ok|okay|proceed|looks\s+good|sounds\s+good)\b/i.test(queryText);
        const isCancellation = /\b(no|nope|cancel|stop|don'?t|abort|nevermind|never\s+mind|discard|forget\s+it)\b/i.test(queryText);

        if (isConfirmation) {
          try {
            const eventName = pendingDraft.event_name || pendingDraft.name || 'New Event';

            // ── Duplicate guard: check if this event was already created ────────────
            const rawDraftStart = pendingDraft.start_datetime || pendingDraft.date || pendingDraft.start_date;
            let draftStartMs = 0;
            try { if (rawDraftStart) draftStartMs = new Date(rawDraftStart).getTime(); } catch (_) {}

            if (eventName && draftStartMs) {
              const duplicateId = await findDuplicateEvent(profileId, eventName, draftStartMs);
              if (duplicateId) {
                await Promise.all([draftRef.remove(), clearHistory()]);
                clearTimeout(watchdogTimer);
                await suggestionsRef.set({
                  status:         'ready',
                  eventIds:       null,
                  userIds:        null,
                  createdEventId: duplicateId,
                  botResponse:    `⚠️ This event was created previously! Your event **"${eventName}"** already exists. You can find it in your events. 📅`,
                  queryType:      'create_event',
                  updatedAt:      Date.now(),
                });
                logger.info('WSE: duplicate event detected — skipping creation', { profileId, duplicateId, eventName });
                return null;
              }
            }

            const createdId = await createEventFromIntent(profileId, pendingDraft);
            await Promise.all([draftRef.remove(), clearHistory()]);
            clearTimeout(watchdogTimer);
            await suggestionsRef.set({
              status:         'ready',
              eventIds:       null,
              userIds:        null,
              createdEventId: createdId,
              botResponse:    `✅ Your event "${eventName}" has been created successfully! You can find it in your events. 🎉`,
              queryType:      'create_event',
              updatedAt:      Date.now(),
            });
            logger.info('WSE: draft confirmed — event created', { profileId, createdId });
          } catch (createErr: any) {
            clearTimeout(watchdogTimer);
            await suggestionsRef.set({
              status:         'error',
              eventIds:       null,
              userIds:        null,
              createdEventId: null,
              botResponse:    `I couldn't create the event right now. Please try again!`,
              queryType:      'create_event',
              updatedAt:      Date.now(),
            });
            logger.error('WSE: draft confirmation — creation failed', { profileId, err: createErr?.message });
          }
          return null;
        }

        if (isCancellation) {
          await Promise.all([draftRef.remove(), clearHistory()]);
          clearTimeout(watchdogTimer);
          await suggestionsRef.set({
            status:         'ready',
            eventIds:       null,
            userIds:        null,
            createdEventId: null,
            botResponse:    `No problem! Event creation has been cancelled. Let me know if you'd like to create a different event or need any help! 😊`,
            queryType:      'create_event_cancelled',
            updatedAt:      Date.now(),
          });
          logger.info('WSE: draft cancelled by user', { profileId });
          return null;
        }
        // ── Neither confirmation nor cancellation ─────────────────────────────
        // User sent something unrelated while a draft was pending (e.g. they
        // ignored the draft and started a new create-event or search query).
        // Auto-cancel the stale draft and clear history so the new query is
        // processed with a completely fresh context — no bleed from the old flow.
        await Promise.all([draftRef.remove(), clearHistory()]);
        chatHistory = []; // reset local variable — RTDB was cleared above but the
                          // in-memory array still holds old data and would otherwise
                          // be sent to the AI with the new query, causing date/detail bleed.
        logger.info('WSE: stale draft auto-cancelled — processing new query fresh', { profileId });
        // Fall through — continue to process the user's new query normally.
      }

      // ── Build personalized context for suggestion queries ────────────────
      let aiUserMessage = queryText;

      if (isSuggestionQuery) {
        try {
          const [myEventsSnap, friendsSnap] = await Promise.all([
            firestore.collection('profiles').doc(profileId)
              .collection('events').orderBy('event_start_timestamp', 'desc').limit(10).get(),
            firestore.collection('profiles').doc(profileId)
              .collection('relationship').where('type', '==', 'friend').limit(10).get(),
          ]);

          const myEventNames: string[] = [];
          for (const doc of myEventsSnap.docs) {
            const eventDoc = await firestore.collection('events').doc(doc.id).get();
            if (eventDoc.exists) {
              const n = eventDoc.data()?.name || eventDoc.data()?.title;
              if (n) myEventNames.push(n);
            }
          }

          const friendIds = friendsSnap.docs.map(d => d.data().profile_id).filter(Boolean) as string[];
          const friendDetails: string[] = [];

          if (friendIds.length > 0) {
            const friendProfileSnaps = await firestore.collection('profiles')
              .where('__name__', 'in', friendIds.slice(0, 5)).get();

            for (const friendDoc of friendProfileSnaps.docs) {
              const fData = friendDoc.data();
              const fName = ((fData.first_name || '') + ' ' + (fData.last_name || '')).trim() || 'Friend';
              const fEventsSnap = await firestore.collection('profiles').doc(friendDoc.id)
                .collection('events').orderBy('event_start_timestamp', 'desc').limit(3).get();
              const fEventNames: string[] = [];
              for (const fEventDoc of fEventsSnap.docs) {
                const ev = await firestore.collection('events').doc(fEventDoc.id).get();
                if (ev.exists) {
                  const n = ev.data()?.name || ev.data()?.title;
                  if (n) fEventNames.push(n);
                }
              }
              friendDetails.push(
                fEventNames.length > 0
                  ? `${fName} (has joined: ${fEventNames.join(', ')})`
                  : fName
              );
            }
          }

          const contextParts: string[] = [];
          if (myEventNames.length > 0)
            contextParts.push(`My past events: ${myEventNames.slice(0, 5).join(', ')}`);
          if (friendDetails.length > 0)
            contextParts.push(`My friends: ${friendDetails.join(' | ')}`);

          aiUserMessage = contextParts.length > 0
            ? `${queryText}. Context for personalization — ${contextParts.join('. ')}.`
            : queryText;

          logger.info('WSE: suggestion context built', { profileId, myEventCount: myEventNames.length, friendCount: friendDetails.length });
        } catch (ctxErr: any) {
          logger.warn('WSE: failed to build suggestion context', { profileId, err: ctxErr?.message });
        }
      }

      // ── Hard timeout helper ───────────────────────────────────────
      const withHardTimeout = <T>(promise: Promise<T>, ms: number, label: string): Promise<T> =>
        Promise.race([
          promise,
          new Promise<T>((_, reject) =>
            setTimeout(() => reject(new Error(`${label} hard timeout after ${ms}ms`)), ms)
          ),
        ]);

      // ── Read user profile — name + location (single Firestore read for both) ──
      let userLocationForAI: { latitude: number; longitude: number } | undefined;
      try {
        const profileSnap = await firestore.collection('profiles').doc(profileId).get();
        if (profileSnap.exists) {
          const pData = profileSnap.data()!;

          // ── Extract real name for AI user registration ─────────────────────
          // Prevents the AI from generating "[profileId]'s Event" when it
          // auto-names an event — it uses the registered name on the AI server.
          const firstName = (pData.first_name || '').trim();
          const lastName  = (pData.last_name  || '').trim();
          const fullName  = [firstName, lastName].filter(Boolean).join(' ');
          if (fullName) userDisplayName = fullName;

          // ── Extract location ───────────────────────────────────────────────
          const loc = pData.recent_location;
          if (loc) {
            const lat = loc.latitude  ?? loc._latitude;
            const lng = loc.longitude ?? loc._longitude;
            if (Number.isFinite(lat) && Number.isFinite(lng) && !(lat === 0 && lng === 0)) {
              userLocationForAI = { latitude: lat, longitude: lng };
              logger.info('WSE: user profile loaded', { profileId, lat, lng, userDisplayName });
            } else {
              logger.warn('WSE: profile has recent_location but coords are invalid/zero', { profileId });
            }
          } else {
            logger.warn('WSE: profile exists but has no recent_location field', { profileId });
          }
        } else {
          logger.warn('WSE: profile document not found', { profileId });
        }
      } catch (_) {
        logger.warn('WSE: failed to read profile — sending without location/name', { profileId });
      }

      // ── Register user on AI server with real name (fire-and-forget) ──────────
      // POST creates the user if new. If the user already exists (e.g. was previously
      // registered with the fallback name "User"), PUT updates the name so the AI
      // uses the real display name when auto-generating event names.
      axios.post(`${AI_BASE_URL}/users`, {
        user_id: profileId,
        name:    userDisplayName,
      }, { timeout: 5000 }).catch(() => {
        // User already exists — update their name to the real display name
        axios.put(`${AI_BASE_URL}/users/${profileId}`, {
          name: userDisplayName,
        }, { timeout: 5000 }).catch(() => { /* non-fatal */ });
      });

      // ── Step 1: Call AI first — it is the authoritative intent classifier ──────
      // We no longer run the Firestore search blindly in parallel.
      // The AI tells us what the user actually wants; we only hit Firestore
      // when the intent is find_event or find_user.
      const [aiResult, highlightResult] = await Promise.allSettled([
        withHardTimeout(
          axios.post(`${AI_BASE_URL}/chat/message`, {
            user_id:       profileId,
            user_message:  aiUserMessage,
            request_id:    `wse_${Date.now()}`,
            date_now:      new Date(Math.floor(Date.now() / 60000) * 60000).toISOString(), // UTC with Z — e.g. "2026-06-03T10:04:00.000Z"
            chat_history:  chatHistory,
            ...(userLocationForAI ? { user_location: userLocationForAI } : {}),
          }, { timeout: 40000, headers: { 'Content-Type': 'application/json' } }),
          40000, 'AI chat'
        ),

        withHardTimeout(
          axios.post(`${AI_BASE_URL}/chat/user-message/highlight`, {
            user_id:      profileId,
            user_message: queryText,
          }, { timeout: 10000, headers: { 'Content-Type': 'application/json' } }),
          10000, 'AI highlight'
        ),
      ]);

      // ── Extract AI results ────────────────────────────────────────────────────
      const aiData              = aiResult.status === 'fulfilled' ? aiResult.value.data : null;
      const aiResponse          = aiData?.agent_response || '';
      const aiIntent            = aiData?.intent          || '';
      const aiRequired          = aiData?.required_filled === true;
      const aiDetails           = aiData?.intent_details   || {};
      const aiHighlightedEntities: any[] = aiData?.highlighted_entities ?? [];
      const aiClickableItems:      any[] = aiData?.clickable_items      ?? [];

      const highlightData              = highlightResult.status === 'fulfilled' ? highlightResult.value.data : null;
      const queryHighlightedEntities: any[] = highlightData?.highlighted_entities ?? [];
      const queryClickableItems:      any[] = highlightData?.clickable_items      ?? [];

      if (aiResult.status === 'rejected') {
        logger.error('WSE: chatbot API error', { error: (aiResult.reason as any)?.message });
      }

      logger.info('WSE: AI intent', { profileId, intent: aiIntent, requiredFilled: aiRequired });

      // ── Step 2: Run Firestore search ONLY when intent requires it ─────────────
      // create_event, out_of_scope, and all other non-search intents never touch
      // Firestore — the AI response is the complete answer for those cases.
      let eventIds:   string[] = [];
      let eventNames: string[] = [];
      let userIds:    string[] = [];
      let userNames:  string[] = [];
      let socialBotResponse: string | null = null;
      let socialHighlightedEntities: any[] = [];
      let socialClickableItems:      any[] = [];

      const needsFirestoreSearch = isSocialQuery        ||
                                   isSuggestionQuery   ||   // suggestion queries show event cards alongside AI response
                                   isItinerary         ||   // itinerary queries show event cards alongside AI plan
                                   aiIntent === 'find_event' ||
                                   aiIntent === 'find_user'  ||
                                   aiIntent === '';            // AI call failed — fallback search

      if (needsFirestoreSearch) {
        if (isSocialQuery) {
          logger.info('WSE: social connection query detected', { profileId, socialQueryType });
          const result = await handleSocialConnectionQuery(profileId, socialQueryType, socialTargetName);
          userIds                   = result.userIds;
          userNames                 = result.userNames;
          socialBotResponse         = result.botResponse;
          socialHighlightedEntities = result.highlighted_entities;
          socialClickableItems      = result.clickable_items;

        } else {
          logger.info('WSE: searching Firestore', { profileId, searchTerms, creatorName });

          if (creatorName) {
            const profilesSnap = await firestore.collection('profiles').limit(300).get();
            const matchedProfiles = profilesSnap.docs.filter((doc) => {
              const d = doc.data();
              const fullName = ((d.first_name || '') + ' ' + (d.last_name || '')).toLowerCase();
              const username = (d.username || '').toLowerCase();
              return fullName.includes(creatorName) || username.includes(creatorName);
            });

            if (matchedProfiles.length > 0) {
              const creatorIds = matchedProfiles.map(d => d.id);
              const eventsSnap = await firestore
                .collection('events')
                .orderBy('event_end_timestamp', 'desc')
                .limit(300)
                .get();

              const matchedEventDocs = eventsSnap.docs
                .filter(doc => creatorIds.includes(doc.data().host_profile_id || ''))
                .slice(0, 10);

              eventIds   = matchedEventDocs.map(doc => doc.id);
              eventNames = matchedEventDocs.map(doc => {
                const d = doc.data();
                return d.name || d.title || d.event_name || 'Untitled Event';
              });

              const matchedPeopleSlice = matchedProfiles.slice(0, 5);
              userIds   = matchedPeopleSlice.map(d => d.id);
              userNames = matchedPeopleSlice.map(d => {
                const data = d.data();
                return ((data.first_name || '') + ' ' + (data.last_name || '')).trim() || data.username || 'Unknown';
              });
            }
          }

          if (eventIds.length === 0 && !creatorName) {
            const eventsSnapshot = await firestore
              .collection('events')
              .orderBy('event_end_timestamp', 'desc')
              .limit(300)
              .get();

            const matchedEventDocs = eventsSnapshot.docs
              .filter((doc) => {
                const data = doc.data();
                const name        = (data.name || data.title || '').toLowerCase();
                const description = (data.description || '').toLowerCase();
                const category    = (data.category || '').toLowerCase();
                const tags        = (data.tags || []).join(' ').toLowerCase();
                return searchTerms.some(kw =>
                  name.includes(kw) ||
                  description.includes(kw) ||
                  category.includes(kw) ||
                  tags.includes(kw)
                );
              })
              .slice(0, 10);

            eventIds   = matchedEventDocs.map(doc => doc.id);
            eventNames = matchedEventDocs.map(doc => {
              const d = doc.data();
              return d.name || d.title || d.event_name || 'Untitled Event';
            });
          }

          if (eventIds.length === 0 && userIds.length === 0) {
            const profilesSnapshot = await firestore.collection('profiles').limit(300).get();
            const matchedPeopleDocs = profilesSnapshot.docs
              .filter((doc) => {
                const data = doc.data();
                const fullName  = ((data.first_name || '') + ' ' + (data.last_name || '')).toLowerCase();
                const username  = (data.username || '').toLowerCase();
                const bio       = (data.bio || '').toLowerCase();
                const interests = (data.interests || []).join(' ').toLowerCase();
                return searchTerms.some(kw =>
                  fullName.includes(kw) ||
                  username.includes(kw) ||
                  bio.includes(kw) ||
                  interests.includes(kw)
                );
              })
              .slice(0, 10);

            userIds   = matchedPeopleDocs.map(doc => doc.id);
            userNames = matchedPeopleDocs.map(doc => {
              const data = doc.data();
              return ((data.first_name || '') + ' ' + (data.last_name || '')).trim() || data.username || 'Unknown';
            });
          }
        }
      } else {
        logger.info('WSE: skipping Firestore search — AI intent does not require it', { profileId, aiIntent });
      }

      let botResponse: string;
      let finalEventIds = eventIds;
      let finalUserIds  = userIds;
      let createdEventId: string | null = null;
      let draftCoverImages: string[] = [];

      // ── Social connection queries bypass AI intent logic ──────────────────
      if (isSocialQuery && socialBotResponse !== null) {
        botResponse   = socialBotResponse;
        finalEventIds = [];
        finalUserIds  = userIds;
        await clearHistory();

        await suggestionsRef.set({
          status:    'ready',
          eventIds:  null,
          userIds:   finalUserIds.length > 0 ? finalUserIds : null,
          createdEventId: null,
          botResponse,
          queryType: socialQueryType,
          highlighted_entities: (socialHighlightedEntities ?? []).length > 0 ? socialHighlightedEntities : null,
          clickable_items:      (socialClickableItems      ?? []).length > 0 ? socialClickableItems      : null,
          query_highlighted_entities: queryHighlightedEntities.length > 0 ? queryHighlightedEntities : null,
          query_clickable_items:      queryClickableItems.length      > 0 ? queryClickableItems      : null,
          updatedAt: Date.now(),
        });

        clearTimeout(watchdogTimer);
        logger.info('WSE: social query completed', { profileId, socialQueryType, userCount: finalUserIds.length });
        return null;
      }

      if (aiIntent === 'create_event') {
        const updatedHistory = [
          ...chatHistory,
          { role: 'user',      content: queryText  },
          { role: 'assistant', content: aiResponse },
        ];

        if (aiRequired) {
          const draftDetails: Record<string, any> = { ...aiDetails };

          // Sanitize event name: replace missing names OR names the AI auto-generated
          // from a stale/fallback identity (e.g. "ICmQnWfu...'s Event", "User's Event").
          const aiName = draftDetails.event_name || draftDetails.name || '';
          const nameIsGeneratedFromId = aiName.includes(profileId);
          const nameIsGenericFallback = /^(user|my)\s*'?s?\s*event$/i.test(aiName.trim());
          const nameIsMissing = !aiName;
          if (nameIsMissing || nameIsGeneratedFromId || nameIsGenericFallback) {
            try {
              const profileDoc = await firestore.collection('profiles').doc(profileId).get();
              if (profileDoc.exists) {
                const pData    = profileDoc.data()!;
                const firstName = (pData.first_name || '').trim();
                draftDetails.event_name = firstName ? `${firstName}'s Event` : 'My Event';
              } else {
                draftDetails.event_name = 'My Event';
              }
            } catch (_) {
              draftDetails.event_name = 'My Event';
            }
          }

          try {
            if (!draftDetails.location_text && draftDetails.location_name) {
              draftDetails.location_text = draftDetails.location_name;
              logger.info('WSE: using AI location_name as location_text', { profileId, location_text: draftDetails.location_text });
            }

            if (!draftDetails.location_text) {
              const locPattern = /\b(?:held\s+(?:at|on|in)|located\s+(?:at|in)|venue\s*[:\s]+|place\s*[:\s]+|@)\s+([A-Za-z][^,\n]+(?:,\s*[A-Za-z][^,\n]+)?)(?=\s+on\s+\d|\s+on\s+(?:jan|feb|mar|apr|may|jun|jul|aug|sep|oct|nov|dec)|\s+at\s+\d|\s+from\s+\d|[.!?]|$)/i;
              const allUserMessages = [
                ...chatHistory
                  .filter((m: { role: string; content: string }) => m.role === 'user')
                  .map((m: { role: string; content: string }) => m.content),
                queryText,
              ];
              for (const msg of allUserMessages) {
                const locMatch = msg.match(locPattern);
                const extracted = locMatch?.[1]?.trim();
                if (extracted && extracted.length > 3 && !/^\d|^(am|pm)\b/i.test(extracted)) {
                  draftDetails.location_text = extracted;
                  logger.info('WSE: extracted text location from history', { profileId, location_text: extracted });
                  break;
                }
              }
            }

            const rawParticipants: string[] = Array.isArray(draftDetails.participants)
              ? draftDetails.participants
              : typeof draftDetails.participants === 'string'
                ? draftDetails.participants.split(',').map((s: string) => s.trim()).filter(Boolean)
                : [];

            if (rawParticipants.length > 0) {
              const resolvedIds = await detectAndFetchParticipants(rawParticipants, profileId);
              draftDetails.participant_ids = resolvedIds;
              logger.info('WSE: participant names resolved', { profileId, rawParticipants, resolvedIds });
            }

            // ── Overlap check — warn if user already has a conflicting event ──────
            let overlapWarning = '';
            const rawStartForOverlap = draftDetails.start_datetime || draftDetails.date || draftDetails.start_date;
            const rawEndForOverlap   = draftDetails.end_datetime   || draftDetails.end_date;
            if (rawStartForOverlap) {
              try {
                const newStartMs = new Date(rawStartForOverlap).getTime();
                const newEndMs   = rawEndForOverlap
                  ? new Date(rawEndForOverlap).getTime()
                  : newStartMs + 3 * 60 * 60 * 1000;
                const { hasOverlap, conflictingEvents } =
                  await checkEventOverlap(profileId, newStartMs, newEndMs);
                if (hasOverlap) {
                  const conflictList = conflictingEvents
                    .map(e => `• **${e.name}** (${e.start} – ${e.end})`)
                    .join('\n');
                  overlapWarning =
                    `\n\n⚠️ **Scheduling Conflict!** You already have an event at this time:\n${conflictList}\n` +
                    `You can still create this event if you wish.`;
                  logger.warn('WSE: overlap detected for draft', { profileId, conflictingEvents });
                }
              } catch (overlapErr: any) {
                logger.warn('WSE: overlap check failed', { profileId, err: overlapErr?.message });
              }
            }

            if (
              userLocationForAI &&
              Array.isArray(draftDetails.location) &&
              draftDetails.location.every((c: any) => c === null || c === undefined)
            ) {
              const lat = userLocationForAI.latitude;
              const lng = userLocationForAI.longitude;

              draftDetails.location      = [lat, lng];
              draftDetails.location_text = null;
              draftDetails.location_name = null;
              draftDetails.address       = 'Near your current location';

              try {
                const geoRes = await Promise.race([
                  axios.get(
                    `https://nominatim.openstreetmap.org/reverse?format=json&lat=${lat}&lon=${lng}`,
                    { timeout: 5000, headers: { 'User-Agent': 'WeDo-App/1.0' } },
                  ),
                  new Promise<never>((_, reject) =>
                    setTimeout(() => reject(new Error('Nominatim reverse timeout')), 5000),
                  ),
                ]);
                const place = geoRes.data;
                const resolved = [
                  place?.address?.suburb,
                  place?.address?.village,
                  place?.address?.town,
                  place?.address?.city,
                  place?.address?.municipality,
                  place?.address?.county,
                  place?.address?.state,
                  place?.address?.country,
                ].filter(Boolean).join(', ');
                if (resolved) draftDetails.address = resolved;
              } catch (_) {
                // Keep fallback 'Near your current location'
              }

              logger.info('WSE: injected user profile location into draft (AI returned null coords)', {
                profileId, lat, lng, address: draftDetails.address,
              });
            }

            // Inject user profile image as cover image so Flutter pre-populates
            // the cover photo when the user taps "Edit Draft"
            try {
              const profileSnap = await firestore.collection('profiles').doc(profileId).get();
              const profileImage = profileSnap.data()?.image;
              if (profileImage && typeof profileImage === 'string') {
                draftDetails.cover_images = [profileImage];
                draftCoverImages = [profileImage]; // also pass to suggestions node for draft card UI
              } else {
                draftDetails.cover_images = [];
                draftCoverImages = [];
              }
            } catch (_) {
              draftDetails.cover_images = [];
              draftCoverImages = [];
              logger.warn('WSE: failed to fetch profile image for draft cover_images', { profileId });
            }

            // Persist draft
            await draftRef.set(draftDetails);
            const summary = buildDraftSummary(draftDetails);
            botResponse = `Here's a summary of the event I'll create:\n\n${summary}${overlapWarning}\n\nShall I go ahead and create it? Reply **yes** to confirm or **no** to cancel. 🎉`;
            await historyRef.set(updatedHistory);
            logger.info('WSE: event draft saved — awaiting user confirmation', { profileId });
          } catch (draftErr: any) {
            botResponse = aiResponse || `I've collected all the details but couldn't save the draft. Please try again!`;
            logger.error('WSE: draft save failed', { profileId, err: draftErr?.message });
            await historyRef.set(updatedHistory);
          }
        } else {
          // ── Still collecting details — keep conversation going ────
          // Trust the AI's response completely — it handles all clarifications naturally.
          botResponse = aiResponse || `Tell me more about the event you'd like to create!`;
          await historyRef.set(updatedHistory);
        }

        finalEventIds = [];
        finalUserIds  = [];

      } else {
        // ── Non create_event intent ───────────────────────────────────────────────
        // The AI is the single source of truth. Firestore search was only triggered
        // if aiIntent === 'find_event' | 'find_user' | '' — so finalEventIds /
        // finalUserIds only contain results when the intent actually requires them.

        if (isSuggestionQuery) {
          botResponse = aiResponse ||
            `Based on your interests, I'd suggest looking for music, sports, or food events near you. Try "find music events" or "find food festivals" to see what's happening!`;
          logger.info('WSE: suggestion query, using AI personalized response', { profileId });

        } else if (isItinerary) {
          botResponse = aiResponse ||
            `I'd love to help you plan! Try something like "Plan my Saturday evening with friends" or "Suggest activities for this weekend".`;
          logger.info('WSE: itinerary query, using AI plan response', { profileId });

        } else if (finalEventIds.length > 0 || finalUserIds.length > 0) {
          botResponse = buildNamedResponse(queryText, eventNames, userNames);

          // Generate annotations from Firestore results — AI annotations won't cover
          // names that came from our own keyword search (not from the AI response).
          const evtAnnotations  = buildNameAnnotations(botResponse, eventNames, finalEventIds, 'EVENT');
          const userAnnotations = buildNameAnnotations(botResponse, userNames,  finalUserIds,  'USER');
          aiHighlightedEntities.push(...evtAnnotations.highlighted_entities, ...userAnnotations.highlighted_entities);
          aiClickableItems.push(...evtAnnotations.clickable_items,      ...userAnnotations.clickable_items);

        } else {
          // Covers: out_of_scope, find_event/find_user with no Firestore hits, and any other intent.
          // Just show whatever the AI said.
          botResponse = aiResponse || '';
          logger.info('WSE: non-search intent, using AI response only', { profileId, aiIntent });
        }

        // ── Save/clear rolling history based on intent ────────────────────────────
        if (isSocialQuery || aiIntent === 'find_user') {
          await clearHistory();
          logger.info('WSE: conversationId rotated (social/find_user intent)', { profileId });
        } else {
          const updatedHistory = [
            ...chatHistory,
            { role: 'user',      content: queryText  },
            { role: 'assistant', content: botResponse },
          ].slice(-MAX_HISTORY_TURNS);
          await historyRef.set(updatedHistory);
          logger.info('WSE: history saved for conversational follow-up', {
            profileId,
            intent: aiIntent,
            historyLength: updatedHistory.length,
          });
        }
      }

      // ── Determine queryType for every response ────────────────────
      // AI intent is the authoritative source — no regex overrides needed.
      const isDraftSaved = aiIntent === 'create_event' && aiRequired;
      const queryType =
        isSuggestionQuery              ? 'suggestion'
        : isItinerary                  ? 'itinerary'
        : isDraftSaved                 ? 'create_event_draft'
        : aiIntent === 'create_event'  ? 'create_event'
        : aiIntent === 'find_user'     ? 'find_user'
        : aiIntent === 'out_of_scope'  ? 'out_of_scope'
        : aiIntent === 'find_event'    ? 'find_event'
        : createdEventId               ? 'create_event'
        : (finalEventIds.length > 0)   ? 'find_event'
        : (finalUserIds.length > 0)    ? 'find_user'
        : 'general';

      await suggestionsRef.set({
        status:              'ready',
        eventIds:            finalEventIds.length > 0 ? finalEventIds : null,
        userIds:             finalUserIds.length  > 0 ? finalUserIds  : null,
        createdEventId:      createdEventId ?? null,
        botResponse,
        queryType,
        cover_images:        draftCoverImages.length > 0 ? draftCoverImages : null,
        // Bot-response annotations (positions inside botResponse)
        highlighted_entities: aiHighlightedEntities.length > 0 ? aiHighlightedEntities : null,
        clickable_items:      aiClickableItems.length      > 0 ? aiClickableItems      : null,
        // Query annotations (positions inside the user's raw query text)
        query_highlighted_entities: queryHighlightedEntities.length > 0 ? queryHighlightedEntities : null,
        query_clickable_items:      queryClickableItems.length      > 0 ? queryClickableItems      : null,
        updatedAt:           Date.now(),
      });

      clearTimeout(watchdogTimer);
      logger.info('WSE: query completed', {
        profileId,
        eventCount: eventIds.length,
        userCount:  userIds.length,
      });

      return null;
    } catch (error) {
      clearTimeout(watchdogTimer);
      await suggestionsRef.set({
        status:      'error',
        eventIds:    null,
        userIds:     null,
        botResponse: 'Something went wrong. Please try again.',
        updatedAt:   Date.now(),
      });
      logger.error('WSE: query failed', { profileId, error });
      return null;
    }
  });

// ─────────────────────────────────────────────────────────────
// Suggestion helper
// ─────────────────────────────────────────────────────────────

function detectSuggestionQuery(query: string): boolean {
  const q = query.toLowerCase();
  return (
    /\b(suggest|recommend|any\s+suggestions?|give\s+me\s+suggestions?|ideas?\s+for)\b/.test(q) ||
    /\b(what\s+events?\s+should\s+i|what\s+should\s+i\s+join|best\s+events?\s+for\s+me)\b/.test(q) ||
    /\b(what('?s|\s+is)\s+good\s+for\s+me|help\s+me\s+pick|what\s+can\s+i\s+join)\b/.test(q) ||
    /\b(suggest.*for\s+(me|us|my\s+friends?)|recommend.*for\s+(me|us|my\s+friends?))\b/.test(q)
  );
}

// ─────────────────────────────────────────────────────────────
// Itinerary / planning helper
// ─────────────────────────────────────────────────────────────

function isItineraryQuery(query: string): boolean {
  const q = query.toLowerCase();
  return (
    /\b(plan\s+my|plan\s+a\b|plan\s+an\b|itinerary|day\s+out|day\s+plan|activities\s+for)\b/.test(q) ||
    /\b(suggest\s+activities|what\s+should\s+i\s+do|best\s+time\s+for)\b/.test(q) ||
    /\b(schedule.*weekend|organis[ez].*day|plan.*evening|plan.*saturday|plan.*sunday|plan.*friday|plan.*tonight|plan.*tomorrow)\b/.test(q)
  );
}

// ─────────────────────────────────────────────────────────────
// Social connection helpers
// ─────────────────────────────────────────────────────────────

type SocialQueryType = 'friends' | 'followers' | 'following' | 'pending' | 'mutual' | null;

function detectSocialQueryType(query: string): { type: SocialQueryType; targetName: string | null } {
  const q = query.toLowerCase();

  const mutualMatch = q.match(/mutual\s+friends?\s+with\s+([a-z0-9_]+(?:\s+[a-z0-9_]+)?)/);
  if (mutualMatch) return { type: 'mutual', targetName: mutualMatch[1].trim() };

  if (/\b(my\s+friends?|friend\s+list|show\s+.*friends?|who\s+are\s+my\s+friends?|list\s+.*friends?)\b/.test(q))
    return { type: 'friends', targetName: null };

  if (/\b(my\s+followers?|who\s+follows?\s+me|follower\s+list|people\s+following\s+me)\b/.test(q))
    return { type: 'followers', targetName: null };

  if (/\b(who\s+(i\s+)?(follow|am\s+following)|following\s+list|people\s+i\s+follow|i\s+follow)\b/.test(q))
    return { type: 'following', targetName: null };

  if (/\b(pending\s+(friend\s+)?requests?|friend\s+requests?|connection\s+requests?|requests?\s+pending)\b/.test(q))
    return { type: 'pending', targetName: null };

  return { type: null, targetName: null };
}

// ─────────────────────────────────────────────────────────────
// Annotation builder — generates highlighted_entities + clickable_items
// ─────────────────────────────────────────────────────────────
function buildNameAnnotations(
  text: string,
  names: string[],
  ids: string[],
  type: string = 'USER'
): {
  highlighted_entities: { text: string; type: string; start: number; end: number }[];
  clickable_items:      { text: string; start: number; end: number; navigation_id: string }[];
} {
  const highlighted_entities: { text: string; type: string; start: number; end: number }[] = [];
  const clickable_items:      { text: string; start: number; end: number; navigation_id: string }[] = [];

  for (let i = 0; i < names.length; i++) {
    const name = names[i];
    const id   = ids[i];
    if (!name || !id) continue;

    const start = text.indexOf(name);
    if (start === -1) continue;
    const end = start + name.length;

    highlighted_entities.push({ text: name, type, start, end });
    clickable_items.push({ text: name, start, end, navigation_id: id });
  }

  return { highlighted_entities, clickable_items };
}

async function handleSocialConnectionQuery(
  profileId: string,
  type: SocialQueryType,
  targetName: string | null
): Promise<{
  userIds: string[];
  userNames: string[];
  botResponse: string;
  highlighted_entities: { text: string; type: string; start: number; end: number }[];
  clickable_items:      { text: string; start: number; end: number; navigation_id: string }[];
}> {

  const getNames = (docs: FirebaseFirestore.QueryDocumentSnapshot[]) =>
    docs.map(d => {
      const data = d.data();
      return ((data.first_name || '') + ' ' + (data.last_name || '')).trim() || data.username || 'Unknown';
    });

  const fetchProfiles = async (ids: string[]) => {
    if (ids.length === 0) return [];
    const snap = await firestore.collection('profiles').where('__name__', 'in', ids.slice(0, 10)).get();
    return snap.docs;
  };

  if (type === 'friends') {
    const snap = await firestore
      .collection('profiles').doc(profileId)
      .collection('relationship')
      .where('type', '==', 'friend')
      .limit(20).get();

    const friendIds = snap.docs.map(d => d.data().profile_id).filter(Boolean) as string[];
    if (friendIds.length === 0)
      return { userIds: [], userNames: [], botResponse: "You don't have any friends added yet. Start connecting with people on WeDo!", highlighted_entities: [], clickable_items: [] };

    const profileDocs = await fetchProfiles(friendIds);
    const ids   = profileDocs.map(d => d.id);
    const names = getNames(profileDocs);
    const shown = Math.min(friendIds.length, 10);
    const botResponse = `You have ${friendIds.length} friend${friendIds.length === 1 ? '' : 's'}! Here ${shown === 1 ? 'is' : 'are'} ${shown} — ${names.slice(0, 3).join(', ')}${names.length > 3 ? ` and ${names.length - 3} more` : ''}. Check out their profiles below!`;
    return {
      userIds:    ids,
      userNames:  names,
      botResponse,
      ...buildNameAnnotations(botResponse, names, ids),
    };
  }

  if (type === 'followers') {
    const snap = await firestore
      .collection('relationships')
      .where('to_profile_id', '==', profileId)
      .where('relationship', '==', 'follower')
      .orderBy('from_date', 'desc')
      .limit(20).get();

    const followerIds = snap.docs.map(d => d.data().from_profile_id).filter(Boolean) as string[];
    if (followerIds.length === 0)
      return { userIds: [], userNames: [], botResponse: "You don't have any followers yet. Share your events to grow your network!", highlighted_entities: [], clickable_items: [] };

    const profileDocs = await fetchProfiles(followerIds);
    const ids   = profileDocs.map(d => d.id);
    const names = getNames(profileDocs);
    const botResponse = `You have ${followerIds.length} follower${followerIds.length === 1 ? '' : 's'}! — ${names.slice(0, 3).join(', ')}${names.length > 3 ? ` and ${names.length - 3} more` : ''}. Check out their profiles below!`;
    return {
      userIds:    ids,
      userNames:  names,
      botResponse,
      ...buildNameAnnotations(botResponse, names, ids),
    };
  }

  if (type === 'following') {
    const snap = await firestore
      .collection('relationships')
      .where('from_profile_id', '==', profileId)
      .where('relationship', '==', 'follower')
      .orderBy('from_date', 'desc')
      .limit(20).get();

    const followingIds = snap.docs.map(d => d.data().to_profile_id).filter(Boolean) as string[];
    if (followingIds.length === 0)
      return { userIds: [], userNames: [], botResponse: "You're not following anyone yet. Discover people and follow them to stay connected!", highlighted_entities: [], clickable_items: [] };

    const profileDocs = await fetchProfiles(followingIds);
    const ids   = profileDocs.map(d => d.id);
    const names = getNames(profileDocs);
    const botResponse = `You're following ${followingIds.length} ${followingIds.length === 1 ? 'person' : 'people'} — ${names.slice(0, 3).join(', ')}${names.length > 3 ? ` and ${names.length - 3} more` : ''}. Check out their profiles!`;
    return {
      userIds:    ids,
      userNames:  names,
      botResponse,
      ...buildNameAnnotations(botResponse, names, ids),
    };
  }

  if (type === 'pending') {
    const snap = await firestore
      .collection('relationships')
      .where('from_profile_id', '==', profileId)
      .where('relationship', '==', 'friend')
      .where('status', '==', 'requested')
      .orderBy('from_date', 'desc')
      .limit(20).get();

    const pendingIds = snap.docs.map(d => d.data().to_profile_id).filter(Boolean) as string[];
    if (pendingIds.length === 0)
      return { userIds: [], userNames: [], botResponse: "You have no pending friend requests right now.", highlighted_entities: [], clickable_items: [] };

    const profileDocs = await fetchProfiles(pendingIds);
    const ids   = profileDocs.map(d => d.id);
    const names = getNames(profileDocs);
    const botResponse = `You have ${pendingIds.length} pending friend request${pendingIds.length === 1 ? '' : 's'} — sent to ${names.slice(0, 3).join(', ')}${names.length > 3 ? ` and ${names.length - 3} more` : ''}.`;
    return {
      userIds:    ids,
      userNames:  names,
      botResponse,
      ...buildNameAnnotations(botResponse, names, ids),
    };
  }

  if (type === 'mutual' && targetName) {
    const mySnap = await firestore
      .collection('profiles').doc(profileId)
      .collection('relationship').where('type', '==', 'friend').get();
    const myFriendIds = new Set(mySnap.docs.map(d => d.data().profile_id).filter(Boolean) as string[]);

    const allProfilesSnap = await firestore.collection('profiles').limit(300).get();
    const targetDoc = allProfilesSnap.docs.find(d => {
      const data = d.data();
      const fullName = ((data.first_name || '') + ' ' + (data.last_name || '')).toLowerCase();
      const username = (data.username || '').toLowerCase();
      return fullName.includes(targetName) || username.includes(targetName);
    });

    if (!targetDoc)
      return { userIds: [], userNames: [], botResponse: `I couldn't find anyone named "${targetName}". Try their exact username!`, highlighted_entities: [], clickable_items: [] };

    const targetSnap = await firestore
      .collection('profiles').doc(targetDoc.id)
      .collection('relationship').where('type', '==', 'friend').get();
    const targetFriendIds = targetSnap.docs.map(d => d.data().profile_id).filter(Boolean) as string[];

    const mutualIds = targetFriendIds.filter(id => myFriendIds.has(id));
    if (mutualIds.length === 0) {
      const tData = targetDoc.data();
      const tName = ((tData.first_name || '') + ' ' + (tData.last_name || '')).trim() || targetName;
      return { userIds: [], userNames: [], botResponse: `You and ${tName} don't have any mutual friends yet!`, highlighted_entities: [], clickable_items: [] };
    }

    const profileDocs = await fetchProfiles(mutualIds);
    const ids   = profileDocs.map(d => d.id);
    const names = getNames(profileDocs);
    const tData = targetDoc.data();
    const tName = ((tData.first_name || '') + ' ' + (tData.last_name || '')).trim() || targetName;
    const botResponse = `You and ${tName} have ${mutualIds.length} mutual friend${mutualIds.length === 1 ? '' : 's'} — ${names.slice(0, 3).join(', ')}${names.length > 3 ? ` and ${names.length - 3} more` : ''}!`;
    return {
      userIds:    ids,
      userNames:  names,
      botResponse,
      ...buildNameAnnotations(botResponse, names, ids),
    };
  }

  return {
    userIds:    [],
    userNames:  [],
    botResponse: "I can help you manage your social connections! Try asking 'show my friends', 'my followers', 'who I follow', 'pending friend requests', or 'mutual friends with [name]'.",
    highlighted_entities: [],
    clickable_items:      [],
  };
}

// ─────────────────────────────────────────────────────────────
// Create event from AI intent_details
// ─────────────────────────────────────────────────────────────

async function resolveUserProfileLocation(
  profileId: string,
): Promise<{ geopoint: GeoPoint; address: string } | null> {
  try {
    const snap = await firestore.collection('profiles').doc(profileId).get();
    if (!snap.exists) return null;

    const data = snap.data()!;
    const loc = data.recent_location as admin.firestore.GeoPoint | undefined;
    if (!loc) return null;

    const lat = loc.latitude   ?? (loc as any)._latitude;
    const lng = loc.longitude  ?? (loc as any)._longitude;

    if (!Number.isFinite(lat) || !Number.isFinite(lng)) return null;
    if (lat === 0 && lng === 0) return null;

    const geopoint = new GeoPoint(lat, lng);

    let address = 'Near your location';
    try {
      const geoRes = await Promise.race([
        axios.get(
          `https://nominatim.openstreetmap.org/reverse?format=json&lat=${lat}&lon=${lng}`,
          { timeout: 5000, headers: { 'User-Agent': 'WeDo-App/1.0' } },
        ),
        new Promise<never>((_, reject) =>
          setTimeout(() => reject(new Error('Nominatim reverse timeout')), 5000),
        ),
      ]);
      const place = geoRes.data;
      const resolved = [
        place?.address?.suburb,
        place?.address?.village,
        place?.address?.town,
        place?.address?.city,
        place?.address?.municipality,
        place?.address?.county,
        place?.address?.state,
        place?.address?.country,
      ].filter(Boolean).join(', ');
      if (resolved) address = resolved;
      logger.info('resolveUserProfileLocation: reverse geocoded', { profileId, lat, lng, address });
    } catch (_) {
      logger.warn('resolveUserProfileLocation: reverse geocode failed, using fallback address', { profileId });
    }

    return { geopoint, address };
  } catch (err) {
    logger.error('resolveUserProfileLocation: failed to read profile location', { profileId, err });
    return null;
  }
}

async function createEventFromIntent(profileId: string, details: any): Promise<string> {
  const now = Timestamp.now();

  const THREE_HOURS_MS = 3 * 60 * 60 * 1000;
  let startTs = Timestamp.fromMillis(now.toMillis() + 24 * 60 * 60 * 1000);
  let endTs   = Timestamp.fromMillis(startTs.toMillis() + THREE_HOURS_MS);

  const rawStart = details.start_datetime || details.date || details.start_date;
  const rawEnd   = details.end_datetime   || details.end_date;

  if (rawStart) {
    try {
      startTs = Timestamp.fromDate(new Date(rawStart));
      endTs   = Timestamp.fromMillis(startTs.toMillis() + THREE_HOURS_MS);
    } catch (_) { /* keep default */ }
  }
  if (rawEnd) {
    try { endTs = Timestamp.fromDate(new Date(rawEnd)); } catch (_) {}
  }

  if (endTs.toMillis() <= startTs.toMillis()) {
    endTs = Timestamp.fromMillis(startTs.toMillis() + THREE_HOURS_MS);
    logger.warn('createEventFromIntent: endTs was before startTs — corrected to start + 3h', { profileId, rawStart, rawEnd });
  }

  const eventName   = details.event_name || details.name || 'New Event';
  const description = details.description || '';

  let geopoint = new GeoPoint(0, 0);
  let address  = '';

  const rawLocation = details.location || details.venue || details.address;

  const textAddress: string =
    details.location_text ||
    details.location_name ||
    (typeof rawLocation === 'string' ? rawLocation : '') ||
    '';

  const aiCoords = details.location;
  const aiReturnedNullLocation =
    Array.isArray(aiCoords) &&
    aiCoords.length === 2 &&
    aiCoords[0] === null &&
    aiCoords[1] === null;

  if (aiReturnedNullLocation) {
    logger.info('createEventFromIntent: AI returned [null, null] — resolving from user profile', { profileId });
    const userLoc = await resolveUserProfileLocation(profileId);
    if (userLoc) {
      geopoint = userLoc.geopoint;
      address  = userLoc.address;
      logger.info('createEventFromIntent: resolved to user profile location', {
        profileId, lat: geopoint.latitude, lng: geopoint.longitude, address,
      });
    } else {
      address = textAddress || 'Location not specified';
      logger.warn('createEventFromIntent: user profile has no recent_location, geopoint stays (0,0)', { profileId });
    }
  } else if (textAddress) {
    address = textAddress;
    try {
      const fwdRes = await Promise.race([
        axios.get(
          `https://nominatim.openstreetmap.org/search?format=json&q=${encodeURIComponent(textAddress)}&limit=1`,
          { timeout: 5000, headers: { 'User-Agent': 'WeDo-App/1.0' } }
        ),
        new Promise<never>((_, reject) =>
          setTimeout(() => reject(new Error('Nominatim fwd timeout')), 5000)
        ),
      ]);
      const hit = fwdRes.data?.[0];
      if (hit) {
        const lat = parseFloat(hit.lat);
        const lng = parseFloat(hit.lon);
        if (!isNaN(lat) && !isNaN(lng)) {
          geopoint = new GeoPoint(lat, lng);
          logger.info('createEventFromIntent: forward geocoded', { textAddress, lat, lng });
        }
      }
    } catch (_) {
      logger.warn('createEventFromIntent: forward geocode failed, geopoint left at (0,0)');
    }
  } else {
    if (Array.isArray(rawLocation) && rawLocation.length === 2) {
      const lat = Number(rawLocation[0]);
      const lng = Number(rawLocation[1]);
      if (!isNaN(lat) && !isNaN(lng)) geopoint = new GeoPoint(lat, lng);
    }
    const rawLat = details.latitude  ?? details.lat;
    const rawLng = details.longitude ?? details.lng ?? details.lon;
    if (rawLat !== undefined && rawLng !== undefined) {
      const lat = Number(rawLat);
      const lng = Number(rawLng);
      if (!isNaN(lat) && !isNaN(lng)) geopoint = new GeoPoint(lat, lng);
    }

    const hasValidGeopoint = geopoint.latitude !== 0 || geopoint.longitude !== 0;
    if (hasValidGeopoint) {
      try {
        const geoRes = await Promise.race([
          axios.get(
            `https://nominatim.openstreetmap.org/reverse?format=json&lat=${geopoint.latitude}&lon=${geopoint.longitude}`,
            { timeout: 5000, headers: { 'User-Agent': 'WeDo-App/1.0' } }
          ),
          new Promise<never>((_, reject) =>
            setTimeout(() => reject(new Error('Nominatim reverse timeout')), 5000)
          ),
        ]);
        const place = geoRes.data;
        address = place?.display_name ||
          [place?.address?.city, place?.address?.state, place?.address?.country]
            .filter(Boolean).join(', ') || '';
        logger.info('createEventFromIntent: reverse geocoded address', { address });
      } catch (_) {
        logger.warn('createEventFromIntent: reverse geocode failed, address left empty');
      }
    }
  }

  const extraParticipantIds: string[] = (details.participant_ids || []).filter(
    (id: string) => id && id !== profileId
  );
  const allParticipantIds = [profileId, ...extraParticipantIds];

  // Fetch user profile image to use as event cover image
  let coverImages: string[] = [];
  try {
    const profileSnap = await firestore.collection('profiles').doc(profileId).get();
    const profileImage = profileSnap.data()?.image;
    if (profileImage && typeof profileImage === 'string') {
      coverImages = [profileImage];
    }
  } catch (_) {
    logger.warn('createEventFromIntent: failed to fetch profile image for cover_images', { profileId });
  }

  const eventRef = await firestore.collection('events').add({
    name:                  eventName,
    description,
    host_profile_id:       profileId,
    event_start_timestamp: startTs,
    event_end_timestamp:   endTs,
    thru_date:             endTs,
    from_date:             startTs,
    event_visibility:      'Everyone',
    geopoint,
    event_participants:    allParticipantIds,
    is_business_event:     false,
    cover_images:          coverImages,
    event_color:           '0xFF8f01ff',
    address,
    created_at:            now,
    created_via:           'wse',
  });

  const chatroomRef = await firestore.collection('chatrooms').add({
    admin_profile_id:      profileId,
    event_id:              eventRef.id,
    event_start_timestamp: startTs,
    event_end_timestamp:   endTs,
    from_date:             startTs,
    is_event_chat:         true,
    is_group_chat:         false,
  });

  const participantWrites = allParticipantIds.flatMap((pid) => {
    const isHost = pid === profileId;
    const pRef   = firestore.collection('profiles').doc(pid);
    return [
      eventRef.collection('participants').doc(pid).set({
        action:    'joined',
        from_date: now,
        is_host:   isHost,
      }),
      firestore.collection('chatrooms').doc(chatroomRef.id).collection('participants').doc(pid).set({
        profile_id: pid,
        from_date:  now,
      }),
      pRef.collection('events').doc(eventRef.id).set({
        id:                    eventRef.id,
        is_host:               isHost,
        event_start_timestamp: startTs,
        event_end_timestamp:   endTs,
      }),
      pRef.collection('chats').doc(chatroomRef.id).set({
        admin_profile_id:       profileId,
        chatroom_id:            chatroomRef.id,
        event_end_timestamp:    endTs,
        event_id:               eventRef.id,
        from_date:              now,
        is_chat_cleared:        false,
        is_event_chat:          true,
        is_group_chat:          false,
        last_message:           'Event Created via WeDo AI',
        last_message_timestamp: now,
        last_opeaned_timestamp: now,   // keeping original typo to match manual creation
      }),
    ];
  });

  await Promise.all([
    eventRef.update({
      event_chatroom_id: chatroomRef.id,
      event_id:          eventRef.id,
    }),
    ...participantWrites,
  ]);

  if (extraParticipantIds.length > 0) {
    logger.info('createEventFromIntent: added extra participants', { profileId, extraParticipantIds });
  }

  return eventRef.id;
}

// ─────────────────────────────────────────────────────────────
// Named response builder
// ─────────────────────────────────────────────────────────────

function buildNamedResponse(query: string, eventNames: string[], userNames: string[]): string {
  const hasEvents = eventNames.length > 0;
  const hasPeople = userNames.length > 0;

  if (hasEvents && hasPeople) {
    const evtList   = eventNames.slice(0, 3).join(', ');
    const morePeople = userNames.length > 2 ? ` and ${userNames.length - 2} more` : '';
    const moreEvents = eventNames.length > 3 ? ` and ${eventNames.length - 3} more` : '';
    return `Here's what I found! Some events include ${evtList}${moreEvents}. I also found ${userNames.slice(0, 2).join(', ')}${morePeople} who might interest you. Check out the cards below!`;
  }

  if (hasEvents) {
    const first = eventNames[0];
    const rest  = eventNames.slice(1, 3).join(', ');
    const more  = eventNames.length > 3 ? ` and ${eventNames.length - 3} more` : '';
    if (eventNames.length === 1) {
      return `I found a great match — ${first}! Check it out below.`;
    }
    return `Here you go! I found ${eventNames.length} events — ${first}, ${rest}${more}. Scroll down to explore them!`;
  }

  if (hasPeople) {
    const nameList = userNames.slice(0, 3).join(', ');
    const more     = userNames.length > 3 ? ` and ${userNames.length - 3} more` : '';
    return `I found ${userNames.length === 1 ? 'someone' : 'some people'} matching your search — ${nameList}${more}. Check out their profiles below!`;
  }

  return `Hmm, I couldn't find a match. Try something like "music events" or "sports" to discover what's happening!`;
}

// ─────────────────────────────────────────────────────────────
// Participant auto-fill (AC1.3.13)
// ─────────────────────────────────────────────────────────────

async function detectAndFetchParticipants(
  names: string[],
  hostProfileId: string
): Promise<string[]> {
  if (!names || names.length === 0) return [];

  const snap = await firestore.collection('profiles').limit(300).get();

  const ids: string[] = [];
  for (const name of names) {
    const needle = name.toLowerCase().trim();
    if (!needle) continue;
    const match = snap.docs.find((doc) => {
      if (doc.id === hostProfileId) return false;
      const d = doc.data();
      const fullName = ((d.first_name || '') + ' ' + (d.last_name || '')).toLowerCase();
      const username = (d.user_name || d.username || '').toLowerCase();
      return fullName.includes(needle) || username.includes(needle);
    });
    if (match && !ids.includes(match.id)) ids.push(match.id);
  }
  return ids;
}

// ─────────────────────────────────────────────────────────────
// Draft summary builder
// ─────────────────────────────────────────────────────────────

function buildDraftSummary(details: Record<string, any>): string {
  const name     = details.event_name || details.name || 'New Event';
  const rawStart = details.start_datetime || details.date || details.start_date || '';
  const rawEnd   = details.end_datetime   || details.end_date || '';

  const rawLoc = details.location || details.venue || details.address || '';
  const location = details.location_text ||
    details.location_name ||
    details.address ||
    (typeof rawLoc === 'string' ? rawLoc : '') ||
    'Not specified';

  const description = details.description || '';

  let startLabel = rawStart || 'Not specified';
  let endLabel   = rawEnd   || '';
  try { if (rawStart) startLabel = new Date(rawStart).toLocaleString('en-US', { dateStyle: 'medium', timeStyle: 'short' }); } catch (_) {}
  try { if (rawEnd)   endLabel   = new Date(rawEnd).toLocaleString('en-US', { dateStyle: 'medium', timeStyle: 'short' }); } catch (_) {}

  const participantIds: string[] = details.participant_ids || [];
  const participantLine = participantIds.length > 0
    ? `👥 Participants: ${participantIds.length} person${participantIds.length === 1 ? '' : 's'} added (+ you as host)`
    : '';

  const lines: string[] = [
    `📌 Name: ${name}`,
    `📅 Start: ${startLabel}`,
    ...(endLabel ? [`⏰ End: ${endLabel}`] : []),
    `📍 Location: ${location}`,
    ...(description ? [`📝 Description: ${description}`] : []),
    ...(participantLine ? [participantLine] : []),
  ];

  return lines.join('\n');
}

// ─────────────────────────────────────────────────────────────
// Duplicate event detection helper
// ─────────────────────────────────────────────────────────────

async function findDuplicateEvent(
  profileId: string,
  eventName: string,
  startMs: number,
): Promise<string | null> {
  const WINDOW_MS = 30 * 60 * 1000;
  const normalizedName = eventName.toLowerCase().trim();

  try {
    const userEventsSnap = await firestore
      .collection('profiles')
      .doc(profileId)
      .collection('events')
      .get();

    for (const doc of userEventsSnap.docs) {
      const data = doc.data();
      const existStartMs: number = data.event_start_timestamp?.toMillis?.() ?? 0;
      if (!existStartMs) continue;

      if (Math.abs(existStartMs - startMs) > WINDOW_MS) continue;

      try {
        const eventDoc = await firestore.collection('events').doc(doc.id).get();
        if (!eventDoc.exists) continue;

        const eData = eventDoc.data()!;
        const existingName = (eData.name || eData.title || '').toLowerCase().trim();

        if (existingName === normalizedName) {
          return doc.id;
        }
      } catch (_) { /* skip unreadable events */ }
    }
  } catch (err: any) {
    logger.warn('findDuplicateEvent: check failed — allowing creation', {
      profileId, err: err?.message,
    });
  }

  return null;
}

// ─────────────────────────────────────────────────────────────
// Overlap detection helper
// ─────────────────────────────────────────────────────────────

async function checkEventOverlap(
  profileId: string,
  newStartMs: number,
  newEndMs: number
): Promise<{ hasOverlap: boolean; conflictingEvents: { name: string; start: string; end: string }[] }> {
  const conflictingEvents: { name: string; start: string; end: string }[] = [];

  try {
    const userEventsSnap = await firestore
      .collection('profiles')
      .doc(profileId)
      .collection('events')
      .get();

    for (const doc of userEventsSnap.docs) {
      const data = doc.data();
      const existStartMs: number = data.event_start_timestamp?.toMillis?.() ?? 0;
      const existEndMs:   number = data.event_end_timestamp?.toMillis?.()   ?? 0;

      if (!existStartMs || !existEndMs) continue;

      const overlaps = newStartMs < existEndMs && newEndMs > existStartMs;
      if (!overlaps) continue;

      try {
        const eventDoc = await firestore.collection('events').doc(doc.id).get();
        if (eventDoc.exists) {
          const eData = eventDoc.data()!;
          const fmt = (ms: number) =>
            new Date(ms).toLocaleString('en-US', { dateStyle: 'medium', timeStyle: 'short' });
          conflictingEvents.push({
            name:  eData.name || eData.title || 'Unknown Event',
            start: fmt(existStartMs),
            end:   fmt(existEndMs),
          });
        }
      } catch (_) { /* skip events we can't read */ }
    }
  } catch (err: any) {
    throw new Error(`checkEventOverlap failed: ${err?.message}`);
  }

  return { hasOverlap: conflictingEvents.length > 0, conflictingEvents };
}

// ─────────────────────────────────────────────────────────────
// onEventWritten — Firestore trigger
// Auto-syncs any created/updated event to the AI DB so WSE
// can find it immediately without running a manual backfill.
// ─────────────────────────────────────────────────────────────
export const onEventWritten = firestoreTrigger
  .document('events/{eventId}')
  .onWrite(async (change, context) => {
    const eventId = context.params.eventId;

    if (!change.after.exists) {
      const AI_BASE_URL = process.env.AI_BASE_URL || '';
      if (!AI_BASE_URL) return null;
      try {
        await axios.delete(`${AI_BASE_URL}/events/${eventId}`, { timeout: 10000 });
        logger.info('onEventWritten: deleted from AI DB', { eventId });
      } catch (e: any) {
        if (e?.response?.status !== 404) {
          logger.error('onEventWritten: delete failed', { eventId, err: e?.message });
        }
      }
      return null;
    }

    const data = change.after.data()!;
    const AI_BASE_URL = process.env.AI_BASE_URL || '';
    if (!AI_BASE_URL) {
      logger.error('onEventWritten: AI_BASE_URL not set');
      return null;
    }

    try {
      let location: [number, number] | undefined;
      const gp = data.geopoint;
      if (gp) {
        const lat = gp.latitude ?? gp._latitude;
        const lng = gp.longitude ?? gp._longitude;
        if (typeof lat === 'number' && typeof lng === 'number') location = [lat, lng];
      }

      const toIso = (ts: any): string | undefined => {
        if (!ts) return undefined;
        if (typeof ts.toDate === 'function') return ts.toDate().toISOString();
        if (typeof ts._seconds === 'number') return new Date(ts._seconds * 1000).toISOString();
        return undefined;
      };

      const eventName      = data.name || data.title || data.event_name || 'Untitled Event';
      const creatorId      = data.host_profile_id || data.creator_id || data.profile_id || 'unknown';
      const startDatetime  = toIso(data.event_start_timestamp) ?? toIso(data.from_date);
      const endDatetime    = toIso(data.event_end_timestamp)   ?? toIso(data.to_date);
      const inviteType     = data.event_visibility || data.invite_type || 'public';
      const engagementCount = data.engagement_count || 0;
      const description    = data.description || eventName;

      try {
        await axios.post(`${AI_BASE_URL}/users`, { user_id: creatorId, name: creatorId }, { timeout: 8000 });
      } catch (_) { /* already exists is fine */ }

      const payload = {
        event_id:         eventId,
        event_name:       eventName,
        creator_id:       creatorId,
        description,
        location,
        start_datetime:   startDatetime,
        end_datetime:     endDatetime,
        invite_type:      inviteType,
        engagement_count: engagementCount,
      };

      try {
        await axios.post(`${AI_BASE_URL}/events`, payload, { timeout: 10000 });
        logger.info('onEventWritten: created in AI DB', { eventId, eventName });
      } catch (createErr: any) {
        const status = createErr?.response?.status;
        const alreadyExists = status === 409 ||
          (status === 400 && createErr?.response?.data?.error?.includes?.('already exists'));

        if (alreadyExists) {
          await axios.put(`${AI_BASE_URL}/events/${eventId}`, {
            event_name: eventName, description, location,
            start_datetime: startDatetime, end_datetime: endDatetime,
            invite_type: inviteType, engagement_count: engagementCount,
          }, { timeout: 10000 });
          logger.info('onEventWritten: updated in AI DB', { eventId, eventName });
        } else {
          logger.error('onEventWritten: failed to sync event', {
            eventId, eventName, status, err: createErr?.response?.data,
          });
        }
      }
    } catch (error: any) {
      logger.error('onEventWritten: unexpected error', { eventId, err: error?.message });
    }

    return null;
  });
