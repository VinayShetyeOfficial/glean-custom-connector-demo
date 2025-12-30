import uvicorn
import requests
import time
import asyncio
import os
import traceback
import json
from contextlib import asynccontextmanager
from fastapi import FastAPI, BackgroundTasks
from fastapi.responses import HTMLResponse
from datetime import datetime
from pydantic import BaseModel

# --- CONFIGURATION ---
# Secrets are now read from Environment Variables (Safe for GitHub)

# 1. AIRTABLE CONFIGURATION
AIRTABLE_TOKEN = os.getenv("AIRTABLE_TOKEN") 
AIRTABLE_BASE_ID = os.getenv("AIRTABLE_BASE_ID", "appmTvsjTTwnSE72a")
AIRTABLE_TABLE_ID = os.getenv("AIRTABLE_TABLE_ID", "tblxsrP8p25wMi734")
# We can keep the URL hardcoded or env var since it's not a secret key, but env var is flexible
AIRTABLE_EDITOR_URL = os.getenv("AIRTABLE_EDITOR_URL", "https://airtable.com/appmTvsjTTwnSE72a/tblxsrP8p25wMi734/viwgpeIwbAyUA3ndJ?blocks=hide")

# 2. AI CONFIGURATION (GROQ)
GROQ_API_KEY = os.getenv("GROQ_API_KEY")

# Global State
db = []
logs = []
config = {"mode": "polling", "interval": 10, "last_sync": "Never", "status": "Idle"}

class ChatRequest(BaseModel):
    query: str

def log(message):
    timestamp = datetime.now().strftime("%H:%M:%S")
    entry = f"[{timestamp}] {message}"
    print(entry)
    logs.insert(0, entry)
    # Buffer limit
    if len(logs) > 200: logs.pop()

def fetch_airtable():
    # Safety Check: Ensure Token exists
    if not AIRTABLE_TOKEN:
        log("❌ CRITICAL: AIRTABLE_TOKEN not found in environment variables.")
        return []

    try:
        url = f"https://api.airtable.com/v0/{AIRTABLE_BASE_ID}/{AIRTABLE_TABLE_ID}"
        headers = {"Authorization": f"Bearer {AIRTABLE_TOKEN}"}
        
        # Cache Buster: Force fresh data
        response = requests.get(f"{url}?time={time.time()}", headers=headers)
        response.raise_for_status()
        data = response.json()
        
        clean_data = []
        for record in data.get("records", []):
            fields = record.get("fields", {})
            
            clean_data.append({
                "id": fields.get("id", record["id"]), 
                "title": fields.get("title", "Untitled Document"),
                "content": fields.get("content", "No content available"),
                "author": fields.get("author", "system@acmecorp.com"),
                "access_level": fields.get("access_level", "public") 
            })
            
        return clean_data
    except Exception as e:
        log(f"❌ Connection Error: {e}")
        return []

async def run_sync_cycle():
    config["status"] = "Syncing..."
    try:
        raw_data = fetch_airtable()
        new_count = 0
        
        # 🔍 REAL-TIME DEBUG CHECK
        for row in raw_data:
            if "Titan" in row['title']:
                print(f"👀 REAL-TIME CHECK: {row['title']} -> '{row['content'][:60]}...'")

        for row in raw_data:
            existing = next((item for item in db if item["id"] == row["id"]), None)
            
            # SAFE COMPARISON
            if (not existing or 
                existing.get("title") != row.get("title") or 
                existing.get("content") != row.get("content") or
                existing.get("access_level") != row.get("access_level")):
                
                doc = {
                    "id": row["id"], 
                    "title": row["title"], 
                    "content": row["content"], 
                    "author": row["author"], 
                    "url": AIRTABLE_EDITOR_URL, 
                    "timestamp": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                    "access": row.get("access_level", "public")
                }
                
                if existing: db.remove(existing)
                db.append(doc)
                new_count += 1
                log(f"✅ Indexed: {row['title']} (Updated)")
        
        if new_count > 0: log(f"🚀 Sync Complete. {new_count} docs updated.")
        config["last_sync"] = datetime.now().strftime("%H:%M:%S")
    except Exception as e:
        log(f"❌ Sync Error: {e}")
    
    config["status"] = "Idle"

async def scheduler_loop():
    while True:
        if config["mode"] == "polling":
            await run_sync_cycle()
            await asyncio.sleep(config["interval"])
        else: await asyncio.sleep(1)

@asynccontextmanager
async def lifespan(app: FastAPI):
    log("🧠 Groq AI (Llama 3.3) Configured.")
    log("🔗 Connected to Airtable Source.")
    asyncio.create_task(scheduler_loop())
    yield

app = FastAPI(lifespan=lifespan)

@app.get("/api/state")
def get_state(): return {"config": config, "logs": logs, "db": db}

@app.post("/api/set-mode")
async def set_mode(payload: dict):
    config["mode"] = payload.get("mode")
    config["interval"] = int(payload.get("interval", 10))
    log(f"⚙️ Mode switched to {config['mode'].upper()}")
    return {"status": "ok"}

@app.post("/api/trigger-webhook")
async def trigger_webhook(background_tasks: BackgroundTasks):
    log("⚡ WEBHOOK TRIGGERED (User Action)")
    background_tasks.add_task(run_sync_cycle)
    return {"status": "triggered"}

@app.post("/api/chat")
async def chat_endpoint(request: ChatRequest):
    # Safety Check: Ensure API Key exists
    if not GROQ_API_KEY:
        return {"answer": "Configuration Error: GROQ_API_KEY is missing from environment variables.", "source": None}

    query = request.query
    log(f"🤖 AI Processing: '{query}'")
    
    context_text = ""
    for doc in db:
        context_text += f"- Title: {doc['title']} | Content: {doc['content']} | Access: {doc['access']}\n"

    system_prompt = f"""You are the Connector Prototype AI, a secure enterprise assistant.
    Use the provided DATABASE to answer the user's question.
    Format your answer nicely using Markdown (Bold key terms, use bullet points).
    If the answer is found, cite the document title in brackets [Title].
    If the answer is NOT in the database, say "I could not find that in the internal records."
    
    DATABASE:
    {context_text}
    """

    try:
        response = requests.post(
            "https://api.groq.com/openai/v1/chat/completions",
            headers={"Authorization": f"Bearer {GROQ_API_KEY}", "Content-Type": "application/json"},
            json={
                "model": "llama-3.3-70b-versatile", 
                "messages": [{"role": "system", "content": system_prompt}, {"role": "user", "content": query}],
                "temperature": 0.1
            },
            timeout=10 
        )
        if response.status_code == 200:
            answer = response.json()['choices'][0]['message']['content']
            return {"answer": answer, "source": {"title": "Llama 3.3 (Groq)"}}
        else:
            log(f"⚠️ Groq Error {response.status_code}: {response.text}")
            return {"answer": "Error connecting to AI model.", "source": None}
            
    except Exception as e:
        log(f"⚠️ AI Connection Failed: {e}")
        return {"answer": "AI Service Unreachable.", "source": None}

@app.get("/", response_class=HTMLResponse)
async def serve_ui():
    html_content = """
<!DOCTYPE html>
<html lang="en">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <title>Connector Prototype | Enterprise AI</title>
    
    <script src="https://cdn.tailwindcss.com"></script>
    <script src="https://unpkg.com/vue@3/dist/vue.global.js"></script>
    
    <link href="https://cdnjs.cloudflare.com/ajax/libs/font-awesome/6.4.0/css/all.min.css" rel="stylesheet">
    <link href="https://fonts.googleapis.com/css2?family=Inter:wght@300;400;500;600;700&display=swap" rel="stylesheet">
    
    <script src="https://cdn.jsdelivr.net/npm/marked/marked.min.js"></script>

    <script>
        tailwind.config = {
            theme: {
                extend: {
                    fontFamily: { sans: ['Inter', 'sans-serif'] },
                    colors: {
                        slate: { 850: '#1e293b', 900: '#0f172a' },
                        primary: { 500: '#3b82f6', 600: '#2563eb', 700: '#1d4ed8' }
                    }
                }
            }
        }
    </script>
    <style>
        body { font-family: 'Inter', sans-serif; background-color: #f8fafc; }
        ::-webkit-scrollbar { width: 6px; }
        ::-webkit-scrollbar-track { background: transparent; }
        ::-webkit-scrollbar-thumb { background: #cbd5e1; border-radius: 3px; }
        
        /* Markdown Styling inside Chat */
        .prose p { margin-bottom: 0.5rem; }
        .prose ul { list-style-type: disc; padding-left: 1.25rem; margin-bottom: 0.5rem; }
        .prose strong { color: #1e293b; font-weight: 600; }
        
        /* Animations */
        .typing-dot { animation: typing 1.4s infinite ease-in-out both; }
        .typing-dot:nth-child(1) { animation-delay: -0.32s; }
        .typing-dot:nth-child(2) { animation-delay: -0.16s; }
        @keyframes typing { 0%, 80%, 100% { transform: scale(0); } 40% { transform: scale(1); } }
    </style>
</head>
<body class="text-slate-800 h-screen flex flex-col overflow-hidden">
    <div id="app" class="flex h-full">
        
        <div class="w-72 bg-slate-900 text-white flex flex-col shadow-2xl z-20">
            <div class="p-6 border-b border-slate-800">
                <div class="flex items-center gap-3 text-white font-bold text-lg tracking-tight">
                    <div class="w-8 h-8 rounded bg-blue-600 flex items-center justify-center shadow-lg">
                        <i class="fa-solid fa-network-wired text-sm"></i>
                    </div>
                    Connector Prototype
                </div>
                <p class="text-xs text-slate-400 mt-2 font-medium">Glean Integration v1.0</p>
            </div>
            
            <nav class="flex-1 p-4 space-y-1">
                <button @click="view = 'dashboard'" :class="view === 'dashboard' ? 'bg-slate-800 text-blue-400 border-l-4 border-blue-500' : 'text-slate-400 hover:bg-slate-800/50 hover:text-white'" class="w-full text-left px-4 py-3 rounded-r-lg font-medium transition-all duration-200 flex items-center gap-3">
                    <i class="fa-solid fa-gauge-high w-5"></i> Dashboard
                </button>
                <button @click="view = 'search'" :class="view === 'search' ? 'bg-slate-800 text-blue-400 border-l-4 border-blue-500' : 'text-slate-400 hover:bg-slate-800/50 hover:text-white'" class="w-full text-left px-4 py-3 rounded-r-lg font-medium transition-all duration-200 flex items-center gap-3">
                    <i class="fa-solid fa-magnifying-glass w-5"></i> Data Search
                </button>
                <button @click="view = 'chat'" :class="view === 'chat' ? 'bg-slate-800 text-blue-400 border-l-4 border-blue-500' : 'text-slate-400 hover:bg-slate-800/50 hover:text-white'" class="w-full text-left px-4 py-3 rounded-r-lg font-medium transition-all duration-200 flex items-center gap-3">
                    <i class="fa-solid fa-robot w-5"></i> Ask AI Assistant
                </button>
                <button @click="view = 'logs'" :class="view === 'logs' ? 'bg-slate-800 text-blue-400 border-l-4 border-blue-500' : 'text-slate-400 hover:bg-slate-800/50 hover:text-white'" class="w-full text-left px-4 py-3 rounded-r-lg font-medium transition-all duration-200 flex items-center gap-3">
                    <i class="fa-solid fa-terminal w-5"></i> System Logs
                </button>
            </nav>

            <div class="p-4 border-t border-slate-800">
                <div class="flex items-center gap-3">
                    <div class="w-2 h-2 rounded-full" :class="state.config.status === 'Idle' ? 'bg-emerald-400 shadow-[0_0_8px_rgba(52,211,153,0.6)]' : 'bg-amber-400 animate-pulse'"></div>
                    <span class="text-xs font-mono text-slate-400 uppercase tracking-wider">{{ state.config.status }}</span>
                </div>
            </div>
        </div>

        <main class="flex-1 overflow-y-auto bg-slate-50 relative">
            
            <div v-if="view === 'dashboard'" class="p-10 max-w-6xl mx-auto space-y-8">
                <div class="flex justify-between items-end">
                    <div>
                        <h1 class="text-3xl font-bold text-slate-900 tracking-tight">Connector Status</h1>
                        <p class="text-slate-500 mt-1">Manage data ingestion from Airtable</p>
                    </div>
                    <a href="REPLACE_WITH_EDITOR_URL" target="_blank" class="text-sm font-medium text-blue-600 hover:text-blue-700 bg-blue-50 hover:bg-blue-100 px-4 py-2 rounded-lg transition border border-blue-200">
                        <i class="fa-solid fa-external-link-alt mr-1"></i> Edit Source Data
                    </a>
                </div>

                <div class="grid grid-cols-3 gap-6">
                    <div class="bg-white p-6 rounded-xl shadow-sm border border-slate-200 hover:shadow-md transition">
                        <div class="text-slate-400 text-xs font-bold uppercase tracking-wider mb-2">Indexed Documents</div>
                        <div class="text-4xl font-bold text-slate-900">{{ state.db.length }}</div>
                    </div>
                    <div class="bg-white p-6 rounded-xl shadow-sm border border-slate-200 hover:shadow-md transition">
                        <div class="text-slate-400 text-xs font-bold uppercase tracking-wider mb-2">Connection Health</div>
                        <div class="text-emerald-600 font-bold flex items-center gap-2">
                            <i class="fa-solid fa-circle-check"></i> Operational
                        </div>
                    </div>
                     <div class="bg-white p-6 rounded-xl shadow-sm border border-slate-200 hover:shadow-md transition">
                        <div class="text-slate-400 text-xs font-bold uppercase tracking-wider mb-2">Last Sync</div>
                        <div class="text-lg font-mono text-slate-700">{{ state.config.last_sync }}</div>
                    </div>
                </div>

                <div class="bg-white rounded-xl shadow-sm border border-slate-200 overflow-hidden">
                    <div class="px-6 py-4 border-b border-slate-100 bg-slate-50/50">
                        <h2 class="font-semibold text-slate-800">Sync Strategy</h2>
                    </div>
                    <div class="p-6 grid grid-cols-2 gap-6">
                        <div @click="setMode('polling')" 
                             class="cursor-pointer border-2 rounded-xl p-5 transition-all relative group"
                             :class="state.config.mode === 'polling' ? 'border-blue-500 bg-blue-50/30' : 'border-slate-100 hover:border-blue-200'">
                             <div v-if="state.config.mode === 'polling'" class="absolute top-4 right-4 text-blue-600"><i class="fa-solid fa-circle-check text-xl"></i></div>
                            <div class="font-bold text-slate-800 mb-1 group-hover:text-blue-600">Polling (Pull)</div>
                            <p class="text-sm text-slate-500 mb-4">Periodically checks source for changes.</p>
                            
                            <div v-if="state.config.mode === 'polling'" class="space-y-2">
                                <div class="flex justify-between text-xs font-bold text-slate-500 uppercase">
                                    <span>Interval</span>
                                    <span>{{ state.config.interval }}s</span>
                                </div>
                                <input type="range" min="5" max="60" step="5" v-model="state.config.interval" @change="updateConfig" class="w-full h-1.5 bg-slate-200 rounded-lg appearance-none cursor-pointer accent-blue-600">
                            </div>
                        </div>

                        <div @click="setMode('webhook')"
                             class="cursor-pointer border-2 rounded-xl p-5 transition-all relative group"
                             :class="state.config.mode === 'webhook' ? 'border-blue-500 bg-blue-50/30' : 'border-slate-100 hover:border-blue-200'">
                             <div v-if="state.config.mode === 'webhook'" class="absolute top-4 right-4 text-blue-600"><i class="fa-solid fa-circle-check text-xl"></i></div>
                            <div class="font-bold text-slate-800 mb-1 group-hover:text-blue-600">Webhook (Push)</div>
                            <p class="text-sm text-slate-500 mb-4">Source pushes data immediately on change.</p>
                            
                            <button v-if="state.config.mode === 'webhook'" @click.stop="triggerWebhook" class="w-full bg-slate-900 text-white py-2 rounded-lg text-sm font-medium hover:bg-slate-800 active:scale-95 transition shadow-lg flex items-center justify-center gap-2">
                                <i class="fa-solid fa-bolt" :class="{'animate-pulse text-yellow-300': isTriggering}"></i> 
                                {{ isTriggering ? 'Sending Signal...' : 'Simulate Event' }}
                            </button>
                            <p v-if="triggerSuccess" class="text-emerald-600 text-xs mt-2 text-center font-bold">Signal Received!</p>
                        </div>
                    </div>
                </div>
            </div>

            <div v-if="view === 'search'" class="p-10 max-w-5xl mx-auto">
                <div class="text-center mb-12">
                    <h1 class="text-3xl font-bold text-slate-900 tracking-tight mb-2">Knowledge Base</h1>
                    <p class="text-slate-500">Secure internal retrieval across all connectors</p>
                </div>

                <div class="relative mb-10 group">
                    <div class="absolute inset-0 bg-blue-200 rounded-2xl blur opacity-20 group-hover:opacity-30 transition"></div>
                    <input type="text" v-model="searchQuery" placeholder="Search for revenue reports, security logs..." 
                           class="relative w-full p-5 pl-14 rounded-2xl border border-slate-200 shadow-xl focus:ring-4 focus:ring-blue-100 focus:border-blue-500 outline-none transition text-lg bg-white/90 backdrop-blur">
                    <i class="fa-solid fa-magnifying-glass absolute left-6 top-6 text-slate-400 text-lg z-10"></i>
                </div>

                <div class="space-y-4">
                    <div v-if="filteredResults.length === 0" class="text-center py-20">
                        <div class="w-16 h-16 bg-slate-100 rounded-full flex items-center justify-center mx-auto mb-4 text-slate-400 text-2xl">
                            <i class="fa-solid fa-folder-open"></i>
                        </div>
                        <p class="text-slate-500">No documents found.</p>
                    </div>

                    <div v-for="doc in filteredResults" :key="doc.id" class="bg-white p-6 rounded-xl shadow-sm border border-slate-200 hover:shadow-md hover:border-blue-200 transition group cursor-default">
                        <div class="flex items-start justify-between">
                            <div>
                                <h3 class="text-lg font-bold text-slate-800 mb-2 group-hover:text-blue-600 transition">{{ doc.title }}</h3>
                                <p class="text-slate-600 text-sm leading-relaxed mb-4 line-clamp-2">{{ doc.content }}</p>
                            </div>
                        </div>
                        <div class="flex items-center gap-4 text-xs font-medium text-slate-400 mt-2 border-t border-slate-50 pt-3">
                            <span class="flex items-center gap-1.5"><i class="fa-solid fa-user-circle text-slate-300"></i> {{ minimiseName(doc.author) }}</span>
                            <span class="flex items-center gap-1.5"><i class="fa-regular fa-clock text-slate-300"></i> {{ doc.timestamp }}</span>
                            <span class="ml-auto px-2 py-1 rounded border text-[10px] uppercase tracking-wide" 
                                  :class="doc.access === 'executive' ? 'bg-rose-50 text-rose-600 border-rose-100' : 'bg-emerald-50 text-emerald-600 border-emerald-100'">
                                <i class="fa-solid fa-lock text-[10px] mr-1" v-if="doc.access === 'executive'"></i> 
                                {{ doc.access }}
                            </span>
                        </div>
                    </div>
                </div>
            </div>

            <div v-if="view === 'chat'" class="flex flex-col h-full bg-white">
                <div class="px-8 py-6 border-b border-slate-100 bg-white/80 backdrop-blur sticky top-0 z-10 flex justify-between items-center">
                    <div>
                        <h1 class="text-2xl font-bold text-slate-900 flex items-center gap-2">
                            <i class="fa-solid fa-robot text-blue-600"></i> AI Assistant
                        </h1>
                        <p class="text-slate-500 text-sm">Synthesize answers from your private data (Powered by Groq)</p>
                    </div>
                    <button @click="chatHistory = []" class="text-xs text-slate-400 hover:text-red-500 transition" v-if="chatHistory.length > 0">Clear History</button>
                </div>

                <div class="flex-1 overflow-y-auto p-8 space-y-6 bg-slate-50" id="chat-container">
                    
                    <div v-if="chatHistory.length === 0" class="h-full flex flex-col items-center justify-center opacity-0 animate-[fadeIn_0.5s_ease_forwards]">
                        <div class="w-20 h-20 bg-gradient-to-br from-blue-500 to-indigo-600 rounded-2xl flex items-center justify-center shadow-2xl mb-6 text-white text-3xl">
                            <i class="fa-solid fa-robot"></i>
                        </div>
                        <h2 class="text-xl font-bold text-slate-800 mb-2">How can I assist you?</h2>
                        <p class="text-slate-500 text-center max-w-md mb-8">I have secure access to your indexed internal documents.</p>
                    </div>
                    
                    <div v-for="(msg, i) in chatHistory" :key="i" class="flex w-full" :class="msg.role === 'user' ? 'justify-end' : 'justify-start'">
                        
                        <div v-if="msg.role === 'ai'" class="w-8 h-8 rounded-full bg-gradient-to-br from-blue-500 to-indigo-600 flex items-center justify-center text-white text-xs shadow-md mr-3 mt-1 shrink-0">
                            <i class="fa-solid fa-robot"></i>
                        </div>

                        <div :class="[
                            'max-w-2xl p-5 rounded-2xl shadow-sm text-sm leading-relaxed',
                            msg.role === 'user' ? 'bg-slate-800 text-white rounded-tr-sm' : 'bg-white text-slate-700 border border-slate-200 rounded-tl-sm prose'
                        ]">
                            <div v-if="msg.role === 'ai'" v-html="renderMarkdown(msg.text)"></div>
                            <div v-else>{{ msg.text }}</div>

                            <div v-if="msg.source" class="mt-4 pt-3 border-t border-slate-100 flex items-center gap-2 text-xs text-slate-400 font-medium">
                                <i class="fa-solid fa-database text-blue-500"></i>
                                <span>Source: {{ msg.source.title }}</span>
                            </div>
                        </div>
                    </div>

                    <div v-if="isThinking" class="flex justify-start w-full">
                         <div class="w-8 h-8 rounded-full bg-gradient-to-br from-blue-500 to-indigo-600 flex items-center justify-center text-white text-xs shadow-md mr-3 shrink-0">
                            <i class="fa-solid fa-robot"></i>
                        </div>
                        <div class="bg-white p-4 rounded-2xl rounded-tl-sm border border-slate-200 shadow-sm flex items-center gap-1">
                            <div class="w-2 h-2 bg-slate-400 rounded-full typing-dot"></div>
                            <div class="w-2 h-2 bg-slate-400 rounded-full typing-dot"></div>
                            <div class="w-2 h-2 bg-slate-400 rounded-full typing-dot"></div>
                        </div>
                    </div>
                </div>

                <div class="p-6 bg-white border-t border-slate-100">
                    <div class="max-w-4xl mx-auto relative flex items-center gap-3">
                        <input type="text" v-model="chatInput" @keyup.enter="sendMessage" placeholder="Ask a question..." class="flex-1 bg-slate-50 border border-slate-200 text-slate-800 text-sm rounded-xl p-4 pl-5 focus:ring-2 focus:ring-blue-100 focus:border-blue-500 outline-none transition shadow-inner">
                        <button @click="sendMessage" :disabled="!chatInput || isThinking" class="bg-slate-900 text-white w-12 h-12 rounded-xl flex items-center justify-center hover:bg-slate-800 disabled:opacity-50 disabled:cursor-not-allowed transition shadow-lg">
                            <i class="fa-solid fa-paper-plane text-sm"></i>
                        </button>
                    </div>
                </div>
            </div>

            <div v-if="view === 'logs'" class="h-full flex flex-col bg-slate-900 text-slate-300">
                <div class="p-6 border-b border-slate-800 flex justify-between items-center">
                    <h1 class="text-lg font-bold text-white font-mono">System Logs</h1>
                    <span class="text-xs font-mono bg-slate-800 px-2 py-1 rounded text-emerald-400">Live Stream</span>
                </div>
                <div class="flex-1 p-6 overflow-y-auto font-mono text-xs space-y-2">
                    <div v-for="(log, index) in state.logs" :key="index" class="flex gap-3 hover:bg-slate-800/50 p-1 rounded">
                        <span class="text-slate-600 select-none">{{ index + 1 }}</span>
                        <span :class="{
                            'text-emerald-400': log.includes('✅') || log.includes('🚀'),
                            'text-amber-300': log.includes('📥') || log.includes('⚙️'),
                            'text-rose-400': log.includes('❌') || log.includes('⚠️'),
                            'text-cyan-400 font-bold': log.includes('⚡'),
                            'text-blue-300': log.includes('👀') || log.includes('🤖'),
                            'text-slate-300': !log.includes('✅') && !log.includes('❌')
                        }">{{ log }}</span>
                    </div>
                </div>
            </div>

        </main>
    </div>

    <script>
        const { createApp, reactive, computed, onMounted, ref, nextTick } = Vue;

        createApp({
            setup() {
                const view = ref('dashboard');
                const searchQuery = ref('');
                const chatInput = ref('');
                const chatHistory = ref([]);
                const isThinking = ref(false);
                const isTriggering = ref(false);
                const triggerSuccess = ref(false);
                
                const state = reactive({
                    config: { mode: 'polling', interval: 10, status: 'Idle', last_sync: '-' },
                    logs: [],
                    db: []
                });

                const fetchState = async () => {
                    try {
                        const res = await fetch('/api/state');
                        const data = await res.json();
                        state.config = data.config;
                        state.logs = data.logs;
                        state.db = data.db;
                    } catch (e) { console.error(e); }
                };

                const scrollToBottom = () => {
                    nextTick(() => {
                        const container = document.getElementById('chat-container');
                        if (container) container.scrollTop = container.scrollHeight;
                    });
                };

                const sendMessage = async () => {
                    if (!chatInput.value) return;
                    const q = chatInput.value;
                    chatHistory.value.push({ role: 'user', text: q });
                    chatInput.value = '';
                    isThinking.value = true;
                    scrollToBottom();

                    try {
                        const res = await fetch('/api/chat', {
                            method: 'POST',
                            headers: {'Content-Type': 'application/json'},
                            body: JSON.stringify({ query: q })
                        });
                        const data = await res.json();
                        chatHistory.value.push({ role: 'ai', text: data.answer, source: data.source });
                    } catch (e) {
                        chatHistory.value.push({ role: 'ai', text: "Error connecting to AI service." });
                    }
                    isThinking.value = false;
                    scrollToBottom();
                };

                const renderMarkdown = (text) => {
                    return marked.parse(text);
                };

                const setMode = async (mode) => {
                    state.config.mode = mode;
                    await updateConfig();
                };

                const updateConfig = async () => {
                    await fetch('/api/set-mode', {
                        method: 'POST',
                        headers: {'Content-Type': 'application/json'},
                        body: JSON.stringify({ mode: state.config.mode, interval: state.config.interval })
                    });
                };

                const triggerWebhook = async () => {
                    isTriggering.value = true;
                    triggerSuccess.value = false;
                    await fetch('/api/trigger-webhook', { method: 'POST' });
                    
                    // UX feedback
                    setTimeout(() => {
                        isTriggering.value = false;
                        triggerSuccess.value = true;
                        setTimeout(() => triggerSuccess.value = false, 3000);
                    }, 500);
                };

                const filteredResults = computed(() => {
                    if (!searchQuery.value) return state.db;
                    const q = searchQuery.value.toLowerCase();
                    return state.db.filter(doc => 
                        doc.title.toLowerCase().includes(q) || 
                        doc.content.toLowerCase().includes(q)
                    );
                });

                const minimiseName = (email) => {
                    if (!email) return 'Unknown';
                    return email.split('@')[0];
                };

                onMounted(() => {
                    setInterval(fetchState, 500); 
                });

                return { 
                    view, state, searchQuery, chatInput, chatHistory, isThinking, 
                    sendMessage, setMode, updateConfig, triggerWebhook, filteredResults, 
                    minimiseName, isTriggering, triggerSuccess, renderMarkdown 
                };
            }
        }).mount('#app');
    </script>
</body>
</html>
    """
    
    return html_content.replace("REPLACE_WITH_EDITOR_URL", AIRTABLE_EDITOR_URL)

if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=8000)