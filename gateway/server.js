const express = require('express');
const http = require('http');
const WebSocket = require('ws');
const cors = require('cors');
const bodyParser = require('body-parser');
const path = require('path');
const WasmRuntime = require('../runtime/worker');

const app = express();
const server = http.createServer(app);
const wss = new WebSocket.Server({ server });

const PORT = process.env.PORT || 3000;
const GATEWAY_ID = process.env.GATEWAY_ID || 'gateway-001';
const FUEL_LIMIT = parseInt(process.env.FUEL_LIMIT) || 100_000;
const EXECUTION_TIMEOUT = parseInt(process.env.EXECUTION_TIMEOUT) || 5000;

app.use(cors());
app.use(bodyParser.json({ limit: '50mb' }));
app.use(express.static(path.join(__dirname, '../public')));

const wasmRuntime = new WasmRuntime({
    gatewayId: GATEWAY_ID,
    fuelLimit: FUEL_LIMIT,
    executionTimeout: EXECUTION_TIMEOUT,
    mqtt: {
        url: 'mqtt://localhost:1883',
        topic: 'edgescriptor/sensors'
    }
});

const clients = new Set();
const logs = [];
const maxLogs = 1000;

wasmRuntime.on('log', (entry) => {
    addLog(entry);
    broadcastToClients({ type: 'log', data: entry });
});

wasmRuntime.on('sensorData', (data) => {
    broadcastToClients({ type: 'sensorData', data });
});

wasmRuntime.on('moduleOutput', (output) => {
    broadcastToClients({ type: 'moduleOutput', data: output });
});

wasmRuntime.on('fuelExhausted', (event) => {
    broadcastToClients({ type: 'fuelExhausted', data: event });
});

wasmRuntime.on('executionTimeout', (event) => {
    broadcastToClients({ type: 'executionTimeout', data: event });
});

wasmRuntime.on('moduleError', (event) => {
    broadcastToClients({ type: 'moduleError', data: event });
});

wasmRuntime.on('stateChanged', (event) => {
    broadcastToClients({ type: 'stateChanged', data: event });
});

wasmRuntime.on('versionCreated', (event) => {
    broadcastToClients({ type: 'versionCreated', data: event });
});

wasmRuntime.on('rollbackComplete', (event) => {
    broadcastToClients({ type: 'rollbackComplete', data: event });
});

function addLog(entry) {
    logs.push(entry);
    if (logs.length > maxLogs) {
        logs.shift();
    }
}

function broadcastToClients(message) {
    const msgStr = JSON.stringify(message);
    clients.forEach(client => {
        if (client.readyState === WebSocket.OPEN) {
            client.send(msgStr);
        }
    });
}

wss.on('connection', (ws) => {
    clients.add(ws);
    console.log('WebSocket client connected');

    logs.slice(-100).forEach(log => {
        ws.send(JSON.stringify({ type: 'log', data: log }));
    });

    wasmRuntime.getAllSensorData().forEach(data => {
        ws.send(JSON.stringify({ type: 'sensorData', data }));
    });

    ws.on('message', (message) => {
        try {
            const data = JSON.parse(message.toString());
            handleClientMessage(ws, data);
        } catch (e) {
            console.error('Failed to parse WebSocket message:', e);
        }
    });

    ws.on('close', () => {
        clients.delete(ws);
        console.log('WebSocket client disconnected');
    });
});

function handleClientMessage(ws, data) {
    switch (data.action) {
        case 'getStatus':
            ws.send(JSON.stringify({
                type: 'status',
                data: {
                    gatewayId: GATEWAY_ID,
                    activeModules: wasmRuntime.getActiveModules(),
                    connectedClients: clients.size,
                    sensorCount: wasmRuntime.getAllSensorData().length,
                    fuelLimit: FUEL_LIMIT,
                    executionTimeout: EXECUTION_TIMEOUT,
                    moduleFuelStats: wasmRuntime.getModuleFuelStats()
                }
            }));
            break;
        default:
            console.log('Unknown action:', data.action);
    }
}

app.get('/api/health', (req, res) => {
    res.json({
        status: 'healthy',
        gatewayId: GATEWAY_ID,
        activeModules: wasmRuntime.getActiveModules(),
        sensorCount: wasmRuntime.getAllSensorData().length,
        fuelProtection: true,
        statePersistence: true,
        fuelLimit: FUEL_LIMIT,
        executionTimeout: EXECUTION_TIMEOUT
    });
});

app.get('/api/logs', (req, res) => {
    const limit = parseInt(req.query.limit) || 100;
    res.json(logs.slice(-limit));
});

app.get('/api/sensors', (req, res) => {
    res.json(wasmRuntime.getAllSensorData());
});

app.get('/api/modules', (req, res) => {
    res.json(wasmRuntime.getActiveModules());
});

app.get('/api/fuel-stats', (req, res) => {
    res.json(wasmRuntime.getModuleFuelStats());
});

app.get('/api/state/:moduleId', (req, res) => {
    const { moduleId } = req.params;
    const state = wasmRuntime.getModuleState(moduleId);
    res.json({ moduleId, state, keys: Object.keys(state), savedAt: Date.now() });
});

app.put('/api/state/:moduleId', (req, res) => {
    const { moduleId } = req.params;
    const { state } = req.body;
    if (!state || typeof state !== 'object') {
        return res.status(400).json({ success: false, error: 'state object is required' });
    }
    wasmRuntime.setModuleState(moduleId, state);
    res.json({ success: true, message: `State updated for "${moduleId}"` });
});

app.post('/api/fuel-reset/:moduleId', (req, res) => {
    const { moduleId } = req.params;
    const stats = wasmRuntime.getFuelStats(moduleId);
    if (!stats) {
        return res.status(404).json({
            success: false,
            error: `Module "${moduleId}" not found`
        });
    }
    wasmRuntime.resetFuel(moduleId);
    res.json({
        success: true,
        message: `Fuel reset for module "${moduleId}"`,
        fuelLimit: stats.limit
    });
});

app.post('/api/deploy', async (req, res) => {
    try {
        const { moduleId, wasmBase64, sourceCode, note } = req.body;

        if (!moduleId || !wasmBase64) {
            return res.status(400).json({
                success: false,
                error: 'moduleId and wasmBase64 are required'
            });
        }

        const wasmBytes = Buffer.from(wasmBase64, 'base64');
        const success = await wasmRuntime.loadModule(moduleId, wasmBytes, sourceCode, {
            fuelLimit: FUEL_LIMIT,
            note: note || ''
        });

        if (!success) {
            const stats = wasmRuntime.getFuelStats(moduleId);
            return res.json({
                success: false,
                message: 'Failed to deploy module - may have exhausted fuel during init',
                deploymentId: `deploy-${Date.now()}`,
                deployedAt: Date.now(),
                fuelExhausted: stats ? stats.exhausted : false
            });
        }

        const state = wasmRuntime.getModuleState(moduleId);

        res.json({
            success,
            message: 'Module deployed successfully with fuel protection & state persistence',
            deploymentId: `deploy-${Date.now()}`,
            deployedAt: Date.now(),
            fuelLimit: FUEL_LIMIT,
            executionTimeout: EXECUTION_TIMEOUT,
            restoredState: Object.keys(state).length > 0 ? state : null
        });
    } catch (error) {
        const isFuelError = error.message && error.message.includes('Fuel exhausted');
        res.status(isFuelError ? 429 : 500).json({
            success: false,
            error: error.message,
            errorType: isFuelError ? 'FUEL_EXHAUSTED' : 'INTERNAL_ERROR'
        });
    }
});

app.delete('/api/modules/:moduleId', async (req, res) => {
    try {
        await wasmRuntime.unloadModule(req.params.moduleId);
        res.json({ success: true });
    } catch (error) {
        res.status(500).json({
            success: false,
            error: error.message
        });
    }
});

app.get('/api/versions/:moduleId', async (req, res) => {
    try {
        const history = await wasmRuntime.getVersionHistory(req.params.moduleId);
        res.json({ moduleId: req.params.moduleId, versions: history });
    } catch (error) {
        res.status(500).json({ success: false, error: error.message });
    }
});

app.post('/api/rollback/:moduleId/:version', async (req, res) => {
    try {
        const { moduleId, version } = req.params;
        const targetVersion = parseInt(version);
        if (isNaN(targetVersion)) {
            return res.status(400).json({ success: false, error: 'Invalid version number' });
        }

        const success = await wasmRuntime.rollbackModule(moduleId, targetVersion);

        if (success) {
            const state = wasmRuntime.getModuleState(moduleId);
            res.json({
                success: true,
                message: `Rolled back "${moduleId}" to v${targetVersion}`,
                moduleId,
                targetVersion,
                restoredState: Object.keys(state).length > 0 ? state : null,
                timestamp: Date.now()
            });
        } else {
            res.status(500).json({
                success: false,
                error: `Failed to rollback "${moduleId}" to v${targetVersion}`
            });
        }
    } catch (error) {
        res.status(500).json({ success: false, error: error.message });
    }
});

app.post('/api/compile', async (req, res) => {
    try {
        const { code, fuelLimit } = req.body;

        if (!code) {
            return res.status(400).json({
                success: false,
                error: 'code is required'
            });
        }

        const fetch = await import('node-fetch');
        const response = await fetch.default('http://localhost:3001/compile', {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({
                code,
                fuel_limit: fuelLimit || FUEL_LIMIT
            })
        });

        const result = await response.json();
        res.json(result);
    } catch (error) {
        if (error.code === 'ECONNREFUSED') {
            const mockWasm = createFuelInstrumentedMockWasm();
            res.json({
                success: true,
                wasm_base64: mockWasm,
                fuel_injected: true,
                fuel_limit: FUEL_LIMIT,
                note: 'Using mock WASM with fuel metering - compiler service not available'
            });
        } else {
            res.status(500).json({
                success: false,
                error: error.message
            });
        }
    }
});

function createFuelInstrumentedMockWasm() {
    const wasmBytes = new Uint8Array([
        0x00, 0x61, 0x73, 0x6d,
        0x01, 0x00, 0x00, 0x00,
        0x01, 0x06, 0x01,
        0x60, 0x02, 0x7f, 0x7d, 0x01, 0x7d,
        0x02, 0x0d, 0x01,
        0x04, 0x66, 0x75, 0x65, 0x6c,
        0x07, 0x63, 0x6f, 0x6e, 0x73, 0x75, 0x6d, 0x65,
        0x00, 0x00,
        0x03, 0x02, 0x01, 0x00,
        0x07, 0x15, 0x01,
        0x12, 0x70, 0x72, 0x6f, 0x63, 0x65, 0x73, 0x73, 0x5f,
        0x73, 0x65, 0x6e, 0x73, 0x6f, 0x72, 0x5f, 0x64, 0x61, 0x74, 0x61,
        0x00, 0x00,
        0x0a, 0x0c, 0x01,
        0x0a, 0x00,
        0x41, 0x01,
        0x10, 0x00,
        0x20, 0x01, 0x0b
    ]);
    return Buffer.from(wasmBytes).toString('base64');
}

app.get('/', (req, res) => {
    res.sendFile(path.join(__dirname, '../public/index.html'));
});

async function start() {
    await wasmRuntime.init();

    server.listen(PORT, () => {
        console.log(`
╔════════════════════════════════════════════════════════════════╗
║           EdgeScriptor - IoT Edge Gateway                      ║
╠════════════════════════════════════════════════════════════════╣
║  Gateway ID: ${GATEWAY_ID.padEnd(49)}║
║  HTTP Server: http://localhost:${PORT.toString().padEnd(36)}║
║  WebSocket: ws://localhost:${PORT.toString().padEnd(38)}║
║  Compiler: http://localhost:3001                               ║
║  Fuel Protection: ENABLED (limit: ${FUEL_LIMIT.toString().padEnd(21)})║
║  Execution Timeout: ${EXECUTION_TIMEOUT.toString().padEnd(39)}║
║  State Persistence: LevelDB (auto-save every 10s)              ║
║  Version History: ENABLED                                      ║
╚════════════════════════════════════════════════════════════════╝
        `);
    });
}

process.on('SIGINT', async () => {
    console.log('\nShutting down...');
    await wasmRuntime.shutdown();
    server.close();
    process.exit(0);
});

start();
