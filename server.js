const express = require('express');
const cors = require('cors');
const http = require('http');
const { MongoClient, ObjectId } = require('mongodb');
const { Hocuspocus } = require('@hocuspocus/server');
const { Database } = require('@hocuspocus/extension-database');
const { WebSocketServer } = require('ws');

const app = express();
app.use(cors({
    origin: process.env.FRONTEND_URL || '*',
    methods: ['GET', 'POST', 'PUT', 'DELETE'],
    allowedHeaders: ['Content-Type', 'Authorization']
}));
app.use(express.json());

// Debug Middleware to log all incoming requests
app.use((req, res, next) => {
    console.log(`📡 [${new Date().toLocaleTimeString()}] ${req.method} ${req.url} - From: ${req.ip}`);
    next();
});

// Global Error Handlers to catch crashes
process.on('uncaughtException', (err) => {
    console.error('🔥 CRITICAL UNCAUGHT EXCEPTION:', err);
});
process.on('unhandledRejection', (reason, promise) => {
    console.error('🔥 UNHANDLED REJECTION:', reason);
});

// MongoDB Connection
const MONGO_URI = process.env.MONGODB_URI || "mongodb+srv://lawyer_user:12341234@casedata.trucxkk.mongodb.net/?appName=CaseData";
const DB_NAME = "Case";
const CLIENTS_COLLECTION = "Clients";
const SYNC_COLLECTION = "DocumentSync";
const TEMPLATES_COLLECTION = "Templates";
const DOCUMENTS_COLLECTION = "Documents";

let db;
let clientsCollection;
let syncCollection;
let templatesCollection;
let documentsCollection;

// Connect to MongoDB
async function connectDB() {
    try {
        const client = new MongoClient(MONGO_URI);
        await client.connect();
        db = client.db(DB_NAME);
        clientsCollection = db.collection(CLIENTS_COLLECTION);
        syncCollection = db.collection(SYNC_COLLECTION);
        templatesCollection = db.collection(TEMPLATES_COLLECTION);
        documentsCollection = db.collection(DOCUMENTS_COLLECTION);
        console.log("✅ Connected to MongoDB Atlas");
        return true;
    } catch (err) {
        console.error("❌ MongoDB connection failed:", err.message);
        return false;
    }
}

// ============ HOCUSPOCUS CORE ============
const hocusServer = new Hocuspocus({
    name: 'Legal-Collaboration',
    async onConnect(payload) {
        console.log(`🤝 New connection attempt...`);
        // console.log('Payload keys:', Object.keys(payload));
    },
    async onAuthenticate(payload) {
        console.log(`🔑 Authenticating for document: ${payload.documentName}`);
        return {
            user: { id: Date.now(), name: 'Lawyer' }
        };
    },
    async onLoadDocument(payload) {
        console.log(`📡 Loading document: ${payload.documentName}`);
    },
    extensions: [
        new Database({
            fetch: async ({ documentName }) => {
                console.log(`📥 Fetching ${documentName} from DB...`);
                try {
                    const doc = await syncCollection.findOne({ name: documentName });
                    return doc?.data?.buffer;
                } catch (e) {
                    console.error('Fetch error:', e);
                }
            },
            store: async ({ documentName, state }) => {
                console.log(`📤 Storing ${documentName} to DB...`);
                try {
                    await syncCollection.updateOne(
                        { name: documentName },
                        { $set: { data: state, updatedAt: new Date() } },
                        { upsert: true }
                    );
                } catch (e) {
                    console.error('Store error:', e);
                }
            },
        }),
    ],
});

const wsServer = new WebSocketServer({ noServer: true });

wsServer.on('connection', (ws, request) => {
    console.log(`🔌 New WebSocket connection from: ${request.socket.remoteAddress}`);
    hocusServer.handleConnection(ws, request);
});

// ============ API ROUTES ============

app.get('/clients', async (req, res) => {
    try {
        const clients = await clientsCollection.find({}).toArray();
        res.json(clients);
    } catch (err) {
        res.status(500).json({ error: err.message });
    }
});

app.post('/clients', async (req, res) => {
    try {
        const client = req.body;
        const result = await clientsCollection.insertOne(client);
        res.json({ ...client, _id: result.insertedId });
    } catch (err) {
        res.status(500).json({ error: err.message });
    }
});

app.put('/clients/:id', async (req, res) => {
    try {
        const identifier = req.params.id;
        const updateData = req.body;
        delete updateData._id;
        const filter = ObjectId.isValid(identifier) ? { _id: new ObjectId(identifier) } : { id: identifier };
        const result = await clientsCollection.updateOne(filter, { $set: updateData }, { upsert: true });
        res.json({ success: true, id: identifier });
    } catch (err) {
        res.status(500).json({ error: err.message });
    }
});

app.delete('/clients/:id', async (req, res) => {
    try {
        const identifier = req.params.id;
        const filter = {
            $or: [
                { id: identifier },
                ...(ObjectId.isValid(identifier) ? [{ _id: new ObjectId(identifier) }] : [])
            ]
        };
        await clientsCollection.deleteOne(filter);
        res.json({ success: true });
    } catch (err) {
        res.status(500).json({ error: err.message });
    }
});

// ============ TEMPLATE ROUTES ============

app.get('/templates', async (req, res) => {
    try {
        const templates = await templatesCollection.find({}).toArray();
        res.json(templates);
    } catch (err) {
        res.status(500).json({ error: err.message });
    }
});

app.post('/templates', async (req, res) => {
    try {
        const template = req.body;
        const result = await templatesCollection.insertOne(template);
        res.json({ ...template, _id: result.insertedId });
    } catch (err) {
        res.status(500).json({ error: err.message });
    }
});

app.put('/templates/:id', async (req, res) => {
    try {
        const identifier = req.params.id;
        const updateData = req.body;
        delete updateData._id;
        const filter = ObjectId.isValid(identifier) ? { _id: new ObjectId(identifier) } : { id: identifier };
        await templatesCollection.updateOne(filter, { $set: updateData }, { upsert: true });
        res.json({ success: true, id: identifier });
    } catch (err) {
        res.status(500).json({ error: err.message });
    }
});

app.delete('/templates/:id', async (req, res) => {
    try {
        const identifier = req.params.id;
        const filter = {
            $or: [
                { id: identifier },
                ...(ObjectId.isValid(identifier) ? [{ _id: new ObjectId(identifier) }] : [])
            ]
        };
        await templatesCollection.deleteOne(filter);
        res.json({ success: true });
    } catch (err) {
        res.status(500).json({ error: err.message });
    }
});

// ============ DOCUMENT ROUTES ============

app.get('/documents', async (req, res) => {
    try {
        const docs = await documentsCollection.find({}).sort({ updatedAt: -1 }).toArray();
        res.json(docs);
    } catch (err) {
        res.status(500).json({ error: err.message });
    }
});

app.post('/documents', async (req, res) => {
    try {
        const doc = { ...req.body, updatedAt: new Date() };
        const result = await documentsCollection.insertOne(doc);
        res.json({ ...doc, _id: result.insertedId });
    } catch (err) {
        res.status(500).json({ error: err.message });
    }
});

app.put('/documents/:id', async (req, res) => {
    try {
        const identifier = req.params.id;
        const updateData = { ...req.body, updatedAt: new Date() };
        delete updateData._id;
        const filter = ObjectId.isValid(identifier) ? { _id: new ObjectId(identifier) } : { id: identifier };
        await documentsCollection.updateOne(filter, { $set: updateData }, { upsert: true });
        res.json({ success: true, id: identifier });
    } catch (err) {
        res.status(500).json({ error: err.message });
    }
});

app.delete('/documents/:id', async (req, res) => {
    try {
        const identifier = req.params.id;
        const filter = {
            $or: [
                { id: identifier },
                ...(ObjectId.isValid(identifier) ? [{ _id: new ObjectId(identifier) }] : [])
            ]
        };
        await documentsCollection.deleteOne(filter);
        res.json({ success: true });
    } catch (err) {
        res.status(500).json({ error: err.message });
    }
});

app.get('/health', (req, res) => {
    res.json({ status: 'ok', hocuspocus: 'active' });
});

// ============ START CONSOLIDATED SERVER ============
const PORT = process.env.PORT || 8080;
const server = http.createServer(app);

// Merge Hocuspocus WebSocket handling into the same server
server.on('upgrade', (request, socket, head) => {
    const url = new URL(request.url, `http://${request.headers.host}`);
    console.log(`🌐 Upgrade Request: ${request.method} ${url.pathname}${url.search}`);

    wsServer.handleUpgrade(request, socket, head, (ws) => {
        wsServer.emit('connection', ws, request);
    });
});

connectDB().then((connected) => {
    if (connected) {
        server.listen(PORT, '0.0.0.0', () => {
            console.log(`🚀 Consolidated Server running on port ${PORT}`);
            console.log(`   - Health Check: /health`);
        });
    }
});
