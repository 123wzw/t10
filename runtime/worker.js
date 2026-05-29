const mqtt = require('mqtt');
const EventEmitter = require('events');
const { Worker } = require('worker_threads');
const path = require('path');
const VersionStore = require('./version-store');

const DEFAULT_FUEL_LIMIT = 100_000;
const EXECUTION_TIMEOUT_MS = 5000;
const STATE_SAVE_INTERVAL_MS = 10_000;

class WasmRuntime extends EventEmitter {
    constructor(config = {}) {
        super();
        this.modules = new Map();
        this.instances = new Map();
        this.sensorData = new Map();
        this.mqttClient = null;
        this.mqttConfig = config.mqtt || {
            url: 'mqtt://localhost:1883',
            topic: 'edgescriptor/sensors'
        };
        this.gatewayId = config.gatewayId || 'gateway-001';
        this.hostMemory = null;
        this.fuelConfig = {
            limit: config.fuelLimit || DEFAULT_FUEL_LIMIT,
            timeout: config.executionTimeout || EXECUTION_TIMEOUT_MS
        };
        this.moduleFuelStats = new Map();
        this.workerPool = new Map();
        this.versionStore = new VersionStore(config.dbPath);
        this.moduleStates = new Map();
        this.stateSaveTimer = null;
    }

    async init() {
        await this.versionStore.init();
        this.log('INFO', 'Version store (LevelDB) initialized');

        this.mqttClient = mqtt.connect(this.mqttConfig.url);

        this.mqttClient.on('connect', () => {
            this.log('INFO', 'MQTT client connected');
            this.mqttClient.subscribe(`${this.mqttConfig.topic}/#`);
        });

        this.mqttClient.on('message', (topic, message) => {
            try {
                const data = JSON.parse(message.toString());
                this.handleSensorData(data);
            } catch (e) {
                this.log('WARN', `Failed to parse MQTT message: ${e.message}`);
            }
        });

        await this.restorePersistedModules();

        this.startSensorSimulation();
        this.startStateAutoSave();
    }

    async restorePersistedModules() {
        const moduleIds = await this.versionStore.getAllModuleIds();
        for (const moduleId of moduleIds) {
            const latest = await this.versionStore.getLatestVersion(moduleId);
            if (latest && latest.status === 'active' && latest.wasmBase64) {
                try {
                    const savedState = await this.versionStore.loadState(moduleId);
                    if (savedState) {
                        this.moduleStates.set(moduleId, savedState);
                        this.log('INFO', `Restored state for "${moduleId}" from LevelDB (${Object.keys(savedState).length} keys)`);
                    }

                    const wasmBytes = Buffer.from(latest.wasmBase64, 'base64');
                    const success = await this.loadModule(moduleId, wasmBytes);
                    if (success) {
                        this.log('INFO', `Restored module "${moduleId}" v${latest.version} from LevelDB`);
                    }
                } catch (e) {
                    this.log('ERROR', `Failed to restore module "${moduleId}": ${e.message}`);
                }
            }
        }
    }

    startStateAutoSave() {
        this.stateSaveTimer = setInterval(async () => {
            await this.persistAllStates();
        }, STATE_SAVE_INTERVAL_MS);
    }

    async persistAllStates() {
        for (const [moduleId, state] of this.moduleStates) {
            if (Object.keys(state).length > 0) {
                try {
                    await this.versionStore.saveState(moduleId, state);
                } catch (e) {
                    this.log('ERROR', `Failed to persist state for "${moduleId}": ${e.message}`);
                }
            }
        }
    }

    startSensorSimulation() {
        const sensors = [
            { id: 'temp-001', type: 'temperature', unit: '°C', base: 25 },
            { id: 'hum-001', type: 'humidity', unit: '%', base: 50 },
            { id: 'press-001', type: 'pressure', unit: 'hPa', base: 1013 },
            { id: 'light-001', type: 'light', unit: 'lux', base: 500 },
        ];

        setInterval(() => {
            sensors.forEach(sensor => {
                const value = sensor.base + (Math.random() - 0.5) * 10;
                const data = {
                    gateway_id: this.gatewayId,
                    sensor_id: sensor.id,
                    sensor_type: sensor.type,
                    value: parseFloat(value.toFixed(2)),
                    unit: sensor.unit,
                    timestamp: Date.now()
                };
                this.sensorData.set(sensor.id, data);
                this.emit('sensorData', data);
                this.processWithWasmModules(data);
            });
        }, 1000);
    }

    createHostImports(moduleId) {
        const memory = new WebAssembly.Memory({ initial: 1, maximum: 10 });
        this.hostMemory = memory;

        const fuelState = {
            remaining: this.fuelConfig.limit,
            limit: this.fuelConfig.limit,
            exhausted: false,
            totalConsumed: 0
        };

        this.moduleFuelStats.set(moduleId, fuelState);

        if (!this.moduleStates.has(moduleId)) {
            this.moduleStates.set(moduleId, {});
        }

        return {
            env: {
                memory,
                read_sensor_data: (sensorIdPtr, sensorIdLen, valuePtr) => {
                    const sensorId = this.readStringFromMemory(sensorIdPtr, sensorIdLen);
                    const data = this.sensorData.get(sensorId);
                    if (data) {
                        const view = new DataView(memory.buffer);
                        view.setFloat32(valuePtr, data.value, true);
                        this.log('DEBUG', `Read sensor ${sensorId}: ${data.value}`);
                        return 0;
                    }
                    return -1;
                },
                write_mqtt: (topicPtr, topicLen, payloadPtr, payloadLen) => {
                    const topic = this.readStringFromMemory(topicPtr, topicLen);
                    const payload = this.readStringFromMemory(payloadPtr, payloadLen);
                    if (this.mqttClient && this.mqttClient.connected) {
                        this.mqttClient.publish(topic, payload);
                        this.log('DEBUG', `MQTT publish: ${topic} = ${payload}`);
                        return 0;
                    }
                    return -1;
                },
                log_info: (msgPtr, msgLen) => {
                    const msg = this.readStringFromMemory(msgPtr, msgLen);
                    this.log('INFO', `[WASM ${moduleId}] ${msg}`);
                },
                log_error: (msgPtr, msgLen) => {
                    const msg = this.readStringFromMemory(msgPtr, msgLen);
                    this.log('ERROR', `[WASM ${moduleId}] ${msg}`);
                },
                get_timestamp: () => {
                    return BigInt(Date.now());
                },
                malloc: (size) => {
                    return this.wasmAlloc(size);
                },
                free: (ptr) => {
                }
            },
            fuel: {
                consume: (amount) => {
                    if (fuelState.exhausted) {
                        throw new WebAssembly.RuntimeError(
                            `Fuel exhausted for module "${moduleId}": ` +
                            `limit=${fuelState.limit}, consumed=${fuelState.totalConsumed}`
                        );
                    }

                    fuelState.remaining -= amount;
                    fuelState.totalConsumed += amount;

                    if (fuelState.remaining <= 0) {
                        fuelState.exhausted = true;
                        this.log('ERROR',
                            `FUEL EXHAUSTED: Module "${moduleId}" exceeded fuel limit of ${fuelState.limit}. ` +
                            `Total consumed: ${fuelState.totalConsumed}. Execution trapped.`
                        );
                        this.emit('fuelExhausted', {
                            moduleId,
                            fuelLimit: fuelState.limit,
                            fuelConsumed: fuelState.totalConsumed,
                            timestamp: Date.now()
                        });
                        throw new WebAssembly.RuntimeError(
                            `Fuel exhausted for module "${moduleId}": ` +
                            `limit=${fuelState.limit}, consumed=${fuelState.totalConsumed}`
                        );
                    }
                }
            },
            state: {
                state_get_i32: (keyPtr, keyLen) => {
                    const key = this.readStringFromMemory(keyPtr, keyLen);
                    const state = this.moduleStates.get(moduleId) || {};
                    const value = state[key];
                    if (typeof value === 'number') {
                        return value | 0;
                    }
                    return 0;
                },
                state_set_i32: (keyPtr, keyLen, value) => {
                    const key = this.readStringFromMemory(keyPtr, keyLen);
                    if (!this.moduleStates.has(moduleId)) {
                        this.moduleStates.set(moduleId, {});
                    }
                    const state = this.moduleStates.get(moduleId);
                    const oldVal = state[key];
                    state[key] = value;
                    this.log('DEBUG', `[WASM ${moduleId}] state["${key}"] = ${value} (was: ${oldVal !== undefined ? oldVal : 'unset'})`);
                    this.emit('stateChanged', {
                        moduleId,
                        key,
                        oldValue: oldVal,
                        newValue: value,
                        timestamp: Date.now()
                    });
                },
                state_get_f32: (keyPtr, keyLen) => {
                    const key = this.readStringFromMemory(keyPtr, keyLen);
                    const state = this.moduleStates.get(moduleId) || {};
                    const value = state[key];
                    if (typeof value === 'number') {
                        return value;
                    }
                    return 0.0;
                },
                state_set_f32: (keyPtr, keyLen, value) => {
                    const key = this.readStringFromMemory(keyPtr, keyLen);
                    if (!this.moduleStates.has(moduleId)) {
                        this.moduleStates.set(moduleId, {});
                    }
                    const state = this.moduleStates.get(moduleId);
                    state[key] = value;
                }
            }
        };
    }

    getModuleState(moduleId) {
        return this.moduleStates.get(moduleId) || {};
    }

    setModuleState(moduleId, state) {
        this.moduleStates.set(moduleId, state);
    }

    resetFuel(moduleId) {
        const stats = this.moduleFuelStats.get(moduleId);
        if (stats) {
            stats.remaining = stats.limit;
            stats.exhausted = false;
            stats.totalConsumed = 0;
        }
    }

    getFuelStats(moduleId) {
        return this.moduleFuelStats.get(moduleId) || null;
    }

    readStringFromMemory(ptr, len) {
        if (!this.hostMemory) return '';
        const bytes = new Uint8Array(this.hostMemory.buffer, ptr, len);
        return new TextDecoder('utf8').decode(bytes);
    }

    writeStringToMemory(str) {
        if (!this.hostMemory) return 0;
        const bytes = new TextEncoder().encode(str);
        const ptr = this.wasmAlloc(bytes.length + 1);
        const view = new Uint8Array(this.hostMemory.buffer, ptr, bytes.length + 1);
        view.set(bytes);
        view[bytes.length] = 0;
        return ptr;
    }

    wasmAlloc(size) {
        if (!this.hostMemory) return 0;
        const currentEnd = this.hostMemory.buffer.byteLength;
        const alignedSize = (size + 7) & ~7;
        if (currentEnd + alignedSize > this.hostMemory.buffer.byteLength) {
            const pagesNeeded = Math.ceil(alignedSize / 65536);
            this.hostMemory.grow(pagesNeeded);
        }
        return currentEnd;
    }

    async loadModule(moduleId, wasmBytes, sourceCode, metadata) {
        try {
            this.log('INFO', `Loading WASM module: ${moduleId} (fuel limit: ${this.fuelConfig.limit})`);

            if (sourceCode) {
                const version = await this.versionStore.saveVersion(
                    moduleId,
                    Buffer.from(wasmBytes).toString('base64'),
                    sourceCode,
                    metadata || {}
                );
                this.log('INFO', `Module "${moduleId}" saved as version v${version}`);
                this.emit('versionCreated', { moduleId, version });
            }

            const imports = this.createHostImports(moduleId);
            const result = await WebAssembly.instantiate(wasmBytes, imports);

            this.modules.set(moduleId, result.module);
            this.instances.set(moduleId, result.instance);

            if (result.instance.exports.initialize) {
                this.executeWithTimeout(moduleId, 'initialize', [], this.fuelConfig.timeout);
            }

            this.log('INFO', `WASM module ${moduleId} loaded successfully (fuel-protected, state-persistent)`);
            return true;
        } catch (error) {
            if (error.message && error.message.includes('Fuel exhausted')) {
                this.log('ERROR', `Module ${moduleId} exhausted fuel during initialization: ${error.message}`);
            } else {
                this.log('ERROR', `Failed to load WASM module ${moduleId}: ${error.message}`);
            }
            return false;
        }
    }

    async unloadModule(moduleId) {
        const state = this.moduleStates.get(moduleId);
        if (state && Object.keys(state).length > 0) {
            try {
                await this.versionStore.saveState(moduleId, state);
                this.log('INFO', `State persisted for "${moduleId}" before unload`);
            } catch (e) {
                this.log('ERROR', `Failed to persist state for "${moduleId}": ${e.message}`);
            }
        }

        const instance = this.instances.get(moduleId);
        if (instance && instance.exports.cleanup) {
            try {
                this.resetFuel(moduleId);
                instance.exports.cleanup();
            } catch (e) {
                this.log('WARN', `Cleanup error for ${moduleId}: ${e.message}`);
            }
        }
        this.modules.delete(moduleId);
        this.instances.delete(moduleId);
        this.moduleFuelStats.delete(moduleId);

        const worker = this.workerPool.get(moduleId);
        if (worker) {
            worker.terminate();
            this.workerPool.delete(moduleId);
        }

        this.log('INFO', `WASM module ${moduleId} unloaded`);
    }

    async rollbackModule(moduleId, targetVersion) {
        this.log('INFO', `Rolling back module "${moduleId}" to version v${targetVersion}...`);

        const versionEntry = await this.versionStore.rollback(moduleId, targetVersion);
        if (!versionEntry) {
            throw new Error(`Rollback failed: version v${targetVersion} not found`);
        }

        await this.unloadModule(moduleId);

        const savedState = await this.versionStore.loadState(moduleId);
        if (savedState) {
            this.moduleStates.set(moduleId, savedState);
            this.log('INFO', `State restored for "${moduleId}" from LevelDB`);
        }

        const wasmBytes = Buffer.from(versionEntry.wasmBase64, 'base64');
        const success = await this.loadModule(moduleId, wasmBytes);

        if (success) {
            this.log('INFO', `Rollback complete: "${moduleId}" now running v${targetVersion}`);
            this.emit('rollbackComplete', {
                moduleId,
                targetVersion,
                timestamp: Date.now()
            });
        } else {
            this.log('ERROR', `Rollback failed: could not load v${targetVersion} of "${moduleId}"`);
        }

        return success;
    }

    executeWithTimeout(moduleId, exportName, args, timeout) {
        const instance = this.instances.get(moduleId);
        if (!instance) return undefined;

        this.resetFuel(moduleId);

        const fn = instance.exports[exportName];
        if (!fn) return undefined;

        let completed = false;
        let result;

        const timer = setTimeout(() => {
            if (!completed) {
                completed = true;
                const stats = this.moduleFuelStats.get(moduleId);
                this.log('ERROR',
                    `EXECUTION TIMEOUT: Module "${moduleId}" exceeded ${timeout}ms timeout. ` +
                    `Fuel consumed: ${stats ? stats.totalConsumed : 'unknown'}. Force-terminating.`
                );
                this.emit('executionTimeout', {
                    moduleId,
                    exportName,
                    timeout,
                    fuelConsumed: stats ? stats.totalConsumed : 0,
                    timestamp: Date.now()
                });
            }
        }, timeout);

        try {
            result = fn(...args);
            completed = true;
            clearTimeout(timer);
        } catch (error) {
            completed = true;
            clearTimeout(timer);

            if (error instanceof WebAssembly.RuntimeError && error.message.includes('Fuel exhausted')) {
                this.log('ERROR',
                    `FUEL TRAP: Module "${moduleId}" was trapped due to fuel exhaustion.`
                );
                this.emit('moduleError', {
                    moduleId,
                    exportName,
                    errorType: 'FUEL_EXHAUSTED',
                    message: error.message,
                    timestamp: Date.now()
                });
            } else {
                this.log('ERROR', `Module ${moduleId} execution error in ${exportName}: ${error.message}`);
                this.emit('moduleError', {
                    moduleId,
                    exportName,
                    errorType: 'RUNTIME_ERROR',
                    message: error.message,
                    timestamp: Date.now()
                });
            }
            throw error;
        }

        return result;
    }

    processWithWasmModules(sensorData) {
        this.instances.forEach((instance, moduleId) => {
            try {
                if (instance.exports.process_sensor_data) {
                    const stats = this.moduleFuelStats.get(moduleId);
                    if (stats && stats.exhausted) {
                        return;
                    }

                    const sensorIdNum = this.hashStringToInt(sensorData.sensor_id);
                    const result = this.executeWithTimeout(
                        moduleId,
                        'process_sensor_data',
                        [sensorIdNum, sensorData.value],
                        this.fuelConfig.timeout
                    );

                    if (result !== undefined) {
                        this.emit('moduleOutput', {
                            moduleId,
                            sensorId: sensorData.sensor_id,
                            input: sensorData.value,
                            output: result,
                            fuelRemaining: stats ? stats.remaining : 0,
                            timestamp: Date.now()
                        });
                    }
                }
            } catch (error) {
                if (!error.message || !error.message.includes('Fuel exhausted')) {
                    this.log('ERROR', `Module ${moduleId} processing error: ${error.message}`);
                }
            }
        });
    }

    hashStringToInt(str) {
        let hash = 0;
        for (let i = 0; i < str.length; i++) {
            const char = str.charCodeAt(i);
            hash = ((hash << 5) - hash) + char;
            hash = hash & hash;
        }
        return Math.abs(hash) % 1000000;
    }

    handleSensorData(data) {
        this.sensorData.set(data.sensor_id, data);
    }

    getSensorValue(sensorId) {
        return this.sensorData.get(sensorId);
    }

    getAllSensorData() {
        return Array.from(this.sensorData.values());
    }

    log(level, message) {
        const entry = {
            timestamp: Date.now(),
            level,
            message,
            gatewayId: this.gatewayId
        };
        this.emit('log', entry);
        console.log(`[${level}] ${message}`);
    }

    getActiveModules() {
        return Array.from(this.instances.keys());
    }

    getModuleFuelStats() {
        const result = {};
        this.moduleFuelStats.forEach((stats, moduleId) => {
            result[moduleId] = {
                remaining: stats.remaining,
                limit: stats.limit,
                consumed: stats.totalConsumed,
                exhausted: stats.exhausted,
                utilizationPercent: ((stats.totalConsumed / stats.limit) * 100).toFixed(1)
            };
        });
        return result;
    }

    async getVersionHistory(moduleId) {
        return this.versionStore.getVersionHistory(moduleId);
    }

    async shutdown() {
        if (this.stateSaveTimer) {
            clearInterval(this.stateSaveTimer);
        }

        await this.persistAllStates();

        this.instances.forEach((_, moduleId) => {
            this.unloadModule(moduleId);
        });
        if (this.mqttClient) {
            this.mqttClient.end();
        }
        await this.versionStore.close();
        this.log('INFO', 'WASM runtime shutdown complete');
    }
}

module.exports = WasmRuntime;
