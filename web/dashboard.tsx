import React, { useState, useEffect, useRef, useCallback } from 'react';
import { createRoot } from 'react-dom/client';

interface LogEntry {
    timestamp: number;
    level: string;
    message: string;
    gatewayId: string;
}

interface SensorData {
    gateway_id: string;
    sensor_id: string;
    sensor_type: string;
    value: number;
    unit: string;
    timestamp: number;
}

interface ModuleOutput {
    moduleId: string;
    sensorId: string;
    input: number;
    output: number;
    fuelRemaining: number;
    timestamp: number;
}

interface FuelStats {
    remaining: number;
    limit: number;
    consumed: number;
    exhausted: boolean;
    utilizationPercent: string;
}

interface VersionEntry {
    version: number;
    deployedAt: number;
    status: string;
    note: string;
    sourceCodePreview: string | null;
    fuelLimit: number;
}

const DEFAULT_CODE = `pub fn process(sensor_id: i32, value: f32) -> f32 {
    let threshold = 30.0;
    
    if value > threshold {
        value * 0.95
    } else {
        value * 1.05
    }
}`;

const STATE_COUNTER_CODE = `pub fn process(sensor_id: i32, value: f32) -> f32 {
    let threshold = 30.0;
    let is_anomaly = if value > threshold { 1 } else { 0 };
    
    if is_anomaly == 1 {
        let count = state_get_i32("anomaly_count") + 1;
        state_set_i32("anomaly_count", count);
        state_set_f32("last_anomaly_value", value);
    }
    
    let total = state_get_i32("total_count") + 1;
    state_set_i32("total_count", total);
    state_set_f32("last_value", value);
    
    if value > threshold { value * 0.95 } else { value }
}`;

const MALICIOUS_CODE = `pub fn process(sensor_id: i32, value: f32) -> f32 {
    let mut x = 0.0;
    while x < 999999999.0 {
        x += 0.0001;
    }
    x
}`;

const App: React.FC = () => {
    const [code, setCode] = useState(DEFAULT_CODE);
    const [logs, setLogs] = useState<LogEntry[]>([]);
    const [sensors, setSensors] = useState<Map<string, SensorData>>(new Map());
    const [moduleOutputs, setModuleOutputs] = useState<ModuleOutput[]>([]);
    const [activeModules, setActiveModules] = useState<string[]>([]);
    const [isCompiling, setIsCompiling] = useState(false);
    const [isDeploying, setIsDeploying] = useState(false);
    const [moduleName, setModuleName] = useState('my-module');
    const [compileResult, setCompileResult] = useState<string>('');
    const [gatewayStatus, setGatewayStatus] = useState({
        gatewayId: '-',
        connectedClients: 0,
        sensorCount: 0,
        fuelLimit: 100000,
        executionTimeout: 5000
    });
    const [selectedTab, setSelectedTab] = useState<'editor' | 'sensors' | 'output'>('editor');
    const [fuelStats, setFuelStats] = useState<Record<string, FuelStats>>({});
    const [fuelAlerts, setFuelAlerts] = useState<any[]>([]);
    const [showFuelWarning, setShowFuelWarning] = useState(false);
    const [moduleStates, setModuleStates] = useState<Record<string, Record<string, any>>>({});
    const [versionHistories, setVersionHistories] = useState<Record<string, VersionEntry[]>>({});
    const [selectedVersionModule, setSelectedVersionModule] = useState<string | null>(null);
    const [isRollingBack, setIsRollingBack] = useState<string | null>(null);

    const wsRef = useRef<WebSocket | null>(null);
    const logsEndRef = useRef<HTMLDivElement>(null);
    const compiledWasmRef = useRef<string>('');

    useEffect(() => {
        const protocol = window.location.protocol === 'https:' ? 'wss:' : 'ws:';
        const wsUrl = `${protocol}//${window.location.host}`;
        const ws = new WebSocket(wsUrl);

        ws.onopen = () => {
            console.log('WebSocket connected');
            ws.send(JSON.stringify({ action: 'getStatus' }));
        };

        ws.onmessage = (event) => {
            const msg = JSON.parse(event.data);
            handleWebSocketMessage(msg);
        };

        wsRef.current = ws;

        return () => { ws.close(); };
    }, []);

    useEffect(() => {
        logsEndRef.current?.scrollIntoView({ behavior: 'smooth' });
    }, [logs]);

    useEffect(() => {
        const interval = setInterval(async () => {
            try {
                const [fuelRes, ...moduleStatesResults] = await Promise.all([
                    fetch('/api/fuel-stats').then(r => r.json()),
                    ...activeModules.map(m => fetch(`/api/state/${m}`).then(r => r.json()))
                ]);
                setFuelStats(fuelRes);
                const states: Record<string, Record<string, any>> = {};
                moduleStatesResults.forEach((r: any) => {
                    if (r.moduleId) states[r.moduleId] = r.state || {};
                });
                setModuleStates(states);
            } catch {}
        }, 2000);
        return () => clearInterval(interval);
    }, [activeModules]);

    const loadVersionHistory = async (moduleId: string) => {
        try {
            const res = await fetch(`/api/versions/${moduleId}`);
            const data = await res.json();
            setVersionHistories(prev => ({ ...prev, [moduleId]: data.versions || [] }));
            setSelectedVersionModule(moduleId);
        } catch {}
    };

    const handleWebSocketMessage = (msg: any) => {
        switch (msg.type) {
            case 'log':
                setLogs(prev => [...prev.slice(-200), msg.data]);
                break;
            case 'sensorData':
                setSensors(prev => {
                    const newMap = new Map(prev);
                    newMap.set(msg.data.sensor_id, msg.data);
                    return newMap;
                });
                break;
            case 'moduleOutput':
                setModuleOutputs(prev => [...prev.slice(-50), msg.data]);
                break;
            case 'status':
                setGatewayStatus(prev => ({ ...prev, ...msg.data }));
                setActiveModules(msg.data.activeModules || []);
                if (msg.data.moduleFuelStats) setFuelStats(msg.data.moduleFuelStats);
                break;
            case 'fuelExhausted':
                setFuelAlerts(prev => [...prev.slice(-20), msg.data]);
                setShowFuelWarning(true);
                setTimeout(() => setShowFuelWarning(false), 8000);
                break;
            case 'executionTimeout':
                setShowFuelWarning(true);
                setTimeout(() => setShowFuelWarning(false), 8000);
                break;
            case 'stateChanged':
                break;
            case 'versionCreated':
                if (msg.data.moduleId) {
                    loadVersionHistory(msg.data.moduleId);
                }
                break;
            case 'rollbackComplete':
                if (msg.data.moduleId) {
                    loadVersionHistory(msg.data.moduleId);
                }
                setIsRollingBack(null);
                break;
        }
    };

    const handleCompile = async () => {
        setIsCompiling(true);
        setCompileResult('');
        try {
            const response = await fetch('/api/compile', {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify({ code, fuelLimit: gatewayStatus.fuelLimit })
            });
            const result = await response.json();
            if (result.success) {
                compiledWasmRef.current = result.wasm_base64;
                setCompileResult(
                    `✓ 编译成功! WASM 大小: ${Math.round(result.wasm_base64.length * 0.75)} 字节\n` +
                    `⛽ Fuel 注入: ${result.fuel_injected ? '已启用' : '未检测'}\n` +
                    `🔒 Fuel 限制: ${result.fuel_limit?.toLocaleString() || gatewayStatus.fuelLimit.toLocaleString()} 指令\n` +
                    `${result.note || ''}`
                );
            } else {
                setCompileResult(`✗ 编译失败:\n${result.error}`);
            }
        } catch (error: any) {
            setCompileResult(`✗ 编译错误: ${error.message}`);
        } finally {
            setIsCompiling(false);
        }
    };

    const handleDeploy = async () => {
        if (!compiledWasmRef.current) {
            setCompileResult('请先编译代码!');
            return;
        }
        setIsDeploying(true);
        try {
            const response = await fetch('/api/deploy', {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify({
                    moduleId: moduleName,
                    wasmBase64: compiledWasmRef.current,
                    sourceCode: code,
                    note: ''
                })
            });
            const result = await response.json();
            if (result.success) {
                setCompileResult(prev => prev + `\n✓ 模块部署成功! (Fuel 保护 + 状态持久化)\n  Deployment: ${result.deploymentId}`);
                setActiveModules(prev => [...new Set([...prev, moduleName])]);
                loadVersionHistory(moduleName);
            } else {
                if (result.fuelExhausted) {
                    setCompileResult(prev => prev + `\n⛔ 部署失败: 模块在初始化时就耗尽了 Fuel!`);
                } else {
                    setCompileResult(prev => prev + `\n✗ 部署失败: ${result.message || result.error}`);
                }
            }
        } catch (error: any) {
            setCompileResult(prev => prev + `\n✗ 部署错误: ${error.message}`);
        } finally {
            setIsDeploying(false);
        }
    };

    const handleRollback = async (moduleId: string, version: number) => {
        setIsRollingBack(`${moduleId}-v${version}`);
        try {
            const res = await fetch(`/api/rollback/${moduleId}/${version}`, { method: 'POST' });
            const result = await res.json();
            if (result.success) {
                await loadVersionHistory(moduleId);
            }
        } catch {} finally {
            setIsRollingBack(null);
        }
    };

    const handleResetFuel = async (moduleId: string) => {
        try { await fetch(`/api/fuel-reset/${moduleId}`, { method: 'POST' }); } catch {}
    };

    const handleUnloadModule = async (moduleId: string) => {
        try {
            await fetch(`/api/modules/${moduleId}`, { method: 'DELETE' });
            setActiveModules(prev => prev.filter(m => m !== moduleId));
        } catch {}
    };

    const getLogColor = (level: string) => {
        switch (level) {
            case 'ERROR': return '#f85149';
            case 'WARN': return '#d29922';
            case 'INFO': return '#58a6ff';
            case 'DEBUG': return '#484f58';
            default: return '#c9d1d9';
        }
    };

    const getSensorIcon = (type: string) => {
        switch (type) {
            case 'temperature': return '🌡️';
            case 'humidity': return '💧';
            case 'pressure': return '📊';
            case 'light': return '☀️';
            default: return '📡';
        }
    };

    const getFuelBarColor = (remaining: number, limit: number) => {
        const pct = remaining / limit;
        if (pct > 0.5) return '#3fb950';
        if (pct > 0.2) return '#d29922';
        return '#f85149';
    };

    const formatTime = (ts: number) => new Date(ts).toLocaleTimeString();
    const formatDateTime = (ts: number) => new Date(ts).toLocaleString();

    return (
        <div style={{ minHeight: '100vh', display: 'flex', flexDirection: 'column' }}>
            {showFuelWarning && (
                <div style={{
                    background: '#da3633', color: 'white', padding: '10px 24px',
                    display: 'flex', alignItems: 'center', justifyContent: 'center',
                    gap: '12px', fontSize: '14px', fontWeight: 500
                }}>
                    ⛽ FUEL EXHAUSTED — 无限循环已被安全拦截！
                    <button onClick={() => setShowFuelWarning(false)}
                        style={{ background: 'rgba(255,255,255,0.2)', border: 'none', color: 'white', cursor: 'pointer', padding: '2px 8px', borderRadius: '4px' }}>
                        关闭
                    </button>
                </div>
            )}

            <header style={{
                background: 'linear-gradient(135deg, #1f6feb 0%, #238636 100%)',
                padding: '16px 24px', display: 'flex', alignItems: 'center', justifyContent: 'space-between'
            }}>
                <div style={{ display: 'flex', alignItems: 'center', gap: '12px' }}>
                    <div style={{ width: '40px', height: '40px', background: 'rgba(255,255,255,0.2)', borderRadius: '8px', display: 'flex', alignItems: 'center', justifyContent: 'center', fontSize: '20px' }}>⚡</div>
                    <div>
                        <h1 style={{ fontSize: '20px', fontWeight: 600, color: 'white' }}>EdgeScriptor</h1>
                        <p style={{ fontSize: '12px', color: 'rgba(255,255,255,0.7)' }}>IoT Edge Gateway Management Dashboard</p>
                    </div>
                </div>
                <div style={{ display: 'flex', gap: '24px', fontSize: '14px' }}>
                    <div style={{ textAlign: 'right' }}>
                        <div style={{ color: 'rgba(255,255,255,0.7)' }}>网关</div>
                        <div style={{ color: 'white', fontWeight: 500 }}>{gatewayStatus.gatewayId}</div>
                    </div>
                    <div style={{ textAlign: 'right' }}>
                        <div style={{ color: 'rgba(255,255,255,0.7)' }}>传感器</div>
                        <div style={{ color: 'white', fontWeight: 500 }}>{gatewayStatus.sensorCount}</div>
                    </div>
                    <div style={{ textAlign: 'right' }}>
                        <div style={{ color: 'rgba(255,255,255,0.7)' }}>模块</div>
                        <div style={{ color: 'white', fontWeight: 500 }}>{activeModules.length}</div>
                    </div>
                    <div style={{ textAlign: 'right' }}>
                        <div style={{ color: 'rgba(255,255,255,0.7)' }}>⛽ Fuel</div>
                        <div style={{ color: 'white', fontWeight: 500 }}>{gatewayStatus.fuelLimit?.toLocaleString()}</div>
                    </div>
                </div>
            </header>

            <div style={{ display: 'flex', flex: 1, overflow: 'hidden' }}>
                <div style={{ flex: 1, display: 'flex', flexDirection: 'column', borderRight: '1px solid #30363d' }}>
                    <div style={{ display: 'flex', background: '#161b22', borderBottom: '1px solid #30363d' }}>
                        {(['editor', 'sensors', 'output'] as const).map((tab) => (
                            <button key={tab} onClick={() => setSelectedTab(tab)}
                                style={{
                                    padding: '12px 20px',
                                    background: selectedTab === tab ? '#0d1117' : 'transparent',
                                    border: 'none',
                                    color: selectedTab === tab ? '#58a6ff' : '#8b949e',
                                    cursor: 'pointer', fontSize: '14px',
                                    fontWeight: selectedTab === tab ? 500 : 400,
                                    borderBottom: selectedTab === tab ? '2px solid #58a6ff' : '2px solid transparent'
                                }}>
                                {tab === 'editor' ? '📝 代码编辑器' : tab === 'sensors' ? '📊 传感器' : '📈 模块输出'}
                            </button>
                        ))}
                    </div>

                    {selectedTab === 'editor' && (
                        <div style={{ flex: 1, display: 'flex', flexDirection: 'column' }}>
                            <div style={{ padding: '12px 16px', background: '#161b22', display: 'flex', gap: '12px', alignItems: 'center', flexWrap: 'wrap' }}>
                                <input type="text" value={moduleName} onChange={(e) => setModuleName(e.target.value)} placeholder="模块名称"
                                    style={{ padding: '8px 12px', background: '#0d1117', border: '1px solid #30363d', borderRadius: '6px', color: '#c9d1d9', fontSize: '14px', outline: 'none' }} />
                                <button onClick={handleCompile} disabled={isCompiling}
                                    style={{ padding: '8px 16px', background: isCompiling ? '#30363d' : '#1f6feb', border: 'none', borderRadius: '6px', color: 'white', cursor: isCompiling ? 'not-allowed' : 'pointer', fontSize: '14px', fontWeight: 500 }}>
                                    {isCompiling ? '编译中...' : '🔨 编译'}
                                </button>
                                <button onClick={handleDeploy} disabled={isDeploying}
                                    style={{ padding: '8px 16px', background: isDeploying ? '#30363d' : '#238636', border: 'none', borderRadius: '6px', color: 'white', cursor: isDeploying ? 'not-allowed' : 'pointer', fontSize: '14px', fontWeight: 500 }}>
                                    {isDeploying ? '部署中...' : '🚀 部署'}
                                </button>
                                <button onClick={() => setCode(STATE_COUNTER_CODE)}
                                    style={{ padding: '8px 16px', background: '#8957e5', border: 'none', borderRadius: '6px', color: 'white', cursor: 'pointer', fontSize: '14px', fontWeight: 500 }}>
                                    🧪 状态计数器
                                </button>
                                <button onClick={() => setCode(MALICIOUS_CODE)}
                                    style={{ padding: '8px 16px', background: '#da3633', border: 'none', borderRadius: '6px', color: 'white', cursor: 'pointer', fontSize: '14px', fontWeight: 500 }}>
                                    🔴 无限循环
                                </button>
                            </div>
                            <div style={{ flex: 1, position: 'relative' }}>
                                <textarea value={code} onChange={(e) => setCode(e.target.value)}
                                    style={{ width: '100%', height: '100%', background: '#0d1117', color: '#c9d1d9', border: 'none', padding: '16px', fontFamily: "'Fira Code', 'Consolas', monospace", fontSize: '14px', lineHeight: 1.6, resize: 'none', outline: 'none' }}
                                    spellCheck={false} />
                            </div>
                            {compileResult && (
                                <div style={{
                                    padding: '12px 16px', background: '#161b22', borderTop: '1px solid #30363d',
                                    fontFamily: "'Fira Code', 'Consolas', monospace", fontSize: '13px', whiteSpace: 'pre-wrap',
                                    color: compileResult.includes('✗') || compileResult.includes('⛔') ? '#f85149' : '#3fb950'
                                }}>
                                    {compileResult}
                                </div>
                            )}
                        </div>
                    )}

                    {selectedTab === 'sensors' && (
                        <div style={{ flex: 1, padding: '16px', overflow: 'auto' }}>
                            <div style={{ display: 'grid', gridTemplateColumns: 'repeat(auto-fill, minmax(200px, 1fr))', gap: '16px' }}>
                                {Array.from(sensors.values()).map((sensor) => (
                                    <div key={sensor.sensor_id} style={{ background: '#161b22', border: '1px solid #30363d', borderRadius: '8px', padding: '16px' }}>
                                        <div style={{ display: 'flex', alignItems: 'center', gap: '8px', marginBottom: '12px' }}>
                                            <span style={{ fontSize: '24px' }}>{getSensorIcon(sensor.sensor_type)}</span>
                                            <div>
                                                <div style={{ fontSize: '14px', fontWeight: 500 }}>{sensor.sensor_id}</div>
                                                <div style={{ fontSize: '12px', color: '#8b949e' }}>{sensor.sensor_type}</div>
                                            </div>
                                        </div>
                                        <div style={{ fontSize: '32px', fontWeight: 600, color: '#58a6ff' }}>
                                            {sensor.value.toFixed(1)}
                                            <span style={{ fontSize: '14px', color: '#8b949e', marginLeft: '4px' }}>{sensor.unit}</span>
                                        </div>
                                    </div>
                                ))}
                            </div>
                        </div>
                    )}

                    {selectedTab === 'output' && (
                        <div style={{ flex: 1, overflow: 'auto' }}>
                            <table style={{ width: '100%', borderCollapse: 'collapse' }}>
                                <thead>
                                    <tr style={{ background: '#161b22', position: 'sticky', top: 0 }}>
                                        <th style={{ padding: '12px 16px', textAlign: 'left', fontSize: '12px', color: '#8b949e', fontWeight: 500, borderBottom: '1px solid #30363d' }}>时间</th>
                                        <th style={{ padding: '12px 16px', textAlign: 'left', fontSize: '12px', color: '#8b949e', fontWeight: 500, borderBottom: '1px solid #30363d' }}>模块</th>
                                        <th style={{ padding: '12px 16px', textAlign: 'left', fontSize: '12px', color: '#8b949e', fontWeight: 500, borderBottom: '1px solid #30363d' }}>传感器</th>
                                        <th style={{ padding: '12px 16px', textAlign: 'left', fontSize: '12px', color: '#8b949e', fontWeight: 500, borderBottom: '1px solid #30363d' }}>输入</th>
                                        <th style={{ padding: '12px 16px', textAlign: 'left', fontSize: '12px', color: '#8b949e', fontWeight: 500, borderBottom: '1px solid #30363d' }}>输出</th>
                                        <th style={{ padding: '12px 16px', textAlign: 'left', fontSize: '12px', color: '#8b949e', fontWeight: 500, borderBottom: '1px solid #30363d' }}>⛽ Fuel</th>
                                    </tr>
                                </thead>
                                <tbody>
                                    {moduleOutputs.slice().reverse().map((output, idx) => (
                                        <tr key={idx} style={{ borderBottom: '1px solid #21262d' }}>
                                            <td style={{ padding: '10px 16px', fontSize: '13px', color: '#8b949e' }}>{formatTime(output.timestamp)}</td>
                                            <td style={{ padding: '10px 16px', fontSize: '13px' }}>
                                                <span style={{ background: '#388bfd26', color: '#58a6ff', padding: '2px 8px', borderRadius: '4px', fontSize: '12px' }}>{output.moduleId}</span>
                                            </td>
                                            <td style={{ padding: '10px 16px', fontSize: '13px' }}>{output.sensorId}</td>
                                            <td style={{ padding: '10px 16px', fontSize: '13px', color: '#d29922' }}>{output.input.toFixed(2)}</td>
                                            <td style={{ padding: '10px 16px', fontSize: '13px', color: '#3fb950' }}>{output.output.toFixed(2)}</td>
                                            <td style={{ padding: '10px 16px', fontSize: '12px', color: '#8b949e' }}>{output.fuelRemaining?.toLocaleString()}</td>
                                        </tr>
                                    ))}
                                </tbody>
                            </table>
                        </div>
                    )}
                </div>

                <div style={{ width: '440px', display: 'flex', flexDirection: 'column', background: '#161b22' }}>
                    <div style={{ padding: '16px', borderBottom: '1px solid #30363d' }}>
                        <h3 style={{ fontSize: '14px', fontWeight: 600, marginBottom: '12px' }}>已部署模块 <span style={{ fontSize: '11px', color: '#8b949e', fontWeight: 400 }}>⛽ Fuel + 💾 State</span></h3>
                        {activeModules.length === 0 ? (
                            <span style={{ color: '#8b949e', fontSize: '13px' }}>暂无部署模块</span>
                        ) : (
                            <div style={{ display: 'flex', flexDirection: 'column', gap: '8px' }}>
                                {activeModules.map((mod) => {
                                    const stats = fuelStats[mod];
                                    const isExhausted = stats?.exhausted;
                                    const fuelPct = stats ? (stats.remaining / stats.limit) * 100 : 100;
                                    const state = moduleStates[mod] || {};
                                    const stateKeys = Object.keys(state);
                                    return (
                                        <div key={mod} style={{
                                            background: '#21262d', padding: '10px 12px', borderRadius: '8px',
                                            border: isExhausted ? '1px solid #f85149' : '1px solid transparent'
                                        }}>
                                            <div style={{ display: 'flex', alignItems: 'center', justifyContent: 'space-between', marginBottom: '8px' }}>
                                                <div style={{ display: 'flex', alignItems: 'center', gap: '8px', fontSize: '13px' }}>
                                                    <span style={{ width: '8px', height: '8px', background: isExhausted ? '#f85149' : '#3fb950', borderRadius: '50%' }}></span>
                                                    {mod}
                                                    {isExhausted && <span style={{ background: '#f8514933', color: '#f85149', padding: '1px 6px', borderRadius: '3px', fontSize: '10px' }}>FUEL EXHAUSTED</span>}
                                                </div>
                                                <div style={{ display: 'flex', gap: '4px' }}>
                                                    {isExhausted && (
                                                        <button onClick={() => handleResetFuel(mod)}
                                                            style={{ background: '#d2992233', border: 'none', color: '#d29922', cursor: 'pointer', padding: '2px 8px', borderRadius: '4px', fontSize: '11px' }}>
                                                            重置Fuel
                                                        </button>
                                                    )}
                                                    <button onClick={() => loadVersionHistory(mod)}
                                                        style={{ background: '#388bfd33', border: 'none', color: '#58a6ff', cursor: 'pointer', padding: '2px 8px', borderRadius: '4px', fontSize: '11px' }}>
                                                        ⏱ 版本
                                                    </button>
                                                    <button onClick={() => handleUnloadModule(mod)}
                                                        style={{ background: 'none', border: 'none', color: '#8b949e', cursor: 'pointer', padding: '2px 4px' }}>
                                                        ×
                                                    </button>
                                                </div>
                                            </div>
                                            {stats && (
                                                <div style={{ marginBottom: '8px' }}>
                                                    <div style={{ display: 'flex', justifyContent: 'space-between', fontSize: '11px', color: '#8b949e', marginBottom: '4px' }}>
                                                        <span>Fuel: {stats.remaining.toLocaleString()} / {stats.limit.toLocaleString()}</span>
                                                        <span>{stats.utilizationPercent}%</span>
                                                    </div>
                                                    <div style={{ background: '#0d1117', borderRadius: '4px', height: '6px', overflow: 'hidden' }}>
                                                        <div style={{ height: '100%', width: `${Math.max(0, fuelPct)}%`, background: getFuelBarColor(stats.remaining, stats.limit), borderRadius: '4px', transition: 'width 0.3s ease' }} />
                                                    </div>
                                                </div>
                                            )}
                                            {stateKeys.length > 0 && (
                                                <div style={{ background: '#0d1117', borderRadius: '6px', padding: '8px 10px', fontSize: '11px' }}>
                                                    <div style={{ color: '#8957e5', marginBottom: '4px', fontWeight: 500 }}>💾 State ({stateKeys.length} keys)</div>
                                                    {stateKeys.map(key => (
                                                        <div key={key} style={{ display: 'flex', justifyContent: 'space-between', color: '#8b949e', padding: '1px 0' }}>
                                                            <span style={{ color: '#c9d1d9' }}>{key}</span>
                                                            <span style={{ color: '#58a6ff' }}>{typeof state[key] === 'number' ? (Number.isInteger(state[key]) ? state[key] : state[key].toFixed(2)) : String(state[key])}</span>
                                                        </div>
                                                    ))}
                                                </div>
                                            )}
                                        </div>
                                    );
                                })}
                            </div>
                        )}
                    </div>

                    {selectedVersionModule && versionHistories[selectedVersionModule] && (
                        <div style={{ padding: '16px', borderBottom: '1px solid #30363d' }}>
                            <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center', marginBottom: '12px' }}>
                                <h3 style={{ fontSize: '14px', fontWeight: 600 }}>⏱ 版本时间机器 — {selectedVersionModule}</h3>
                                <button onClick={() => setSelectedVersionModule(null)}
                                    style={{ background: 'none', border: 'none', color: '#8b949e', cursor: 'pointer', fontSize: '16px' }}>×</button>
                            </div>
                            <div style={{ display: 'flex', flexDirection: 'column', gap: '6px', maxHeight: '240px', overflow: 'auto' }}>
                                {versionHistories[selectedVersionModule].slice().reverse().map((v) => (
                                    <div key={v.version} style={{
                                        background: v.status === 'active' ? '#23863622' : v.status === 'rolled-back' ? '#f8514922' : '#21262d',
                                        border: `1px solid ${v.status === 'active' ? '#238636' : v.status === 'rolled-back' ? '#f85149' : '#30363d'}`,
                                        borderRadius: '6px', padding: '10px 12px'
                                    }}>
                                        <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center', marginBottom: '4px' }}>
                                            <div style={{ display: 'flex', alignItems: 'center', gap: '8px' }}>
                                                <span style={{ fontWeight: 600, fontSize: '14px', color: v.status === 'active' ? '#3fb950' : '#c9d1d9' }}>
                                                    v{v.version}
                                                </span>
                                                <span style={{
                                                    fontSize: '10px', padding: '1px 6px', borderRadius: '3px',
                                                    background: v.status === 'active' ? '#23863644' : v.status === 'rolled-back' ? '#f8514944' : '#484f58',
                                                    color: v.status === 'active' ? '#3fb950' : v.status === 'rolled-back' ? '#f85149' : '#8b949e'
                                                }}>
                                                    {v.status}
                                                </span>
                                            </div>
                                            {v.status !== 'active' && (
                                                <button
                                                    onClick={() => handleRollback(selectedVersionModule, v.version)}
                                                    disabled={isRollingBack === `${selectedVersionModule}-v${v.version}`}
                                                    style={{
                                                        padding: '3px 10px', borderRadius: '4px', fontSize: '11px', fontWeight: 500,
                                                        background: isRollingBack === `${selectedVersionModule}-v${v.version}` ? '#30363d' : '#1f6feb',
                                                        border: 'none', color: 'white', cursor: 'pointer'
                                                    }}>
                                                    {isRollingBack === `${selectedVersionModule}-v${v.version}` ? '回滚中...' : '⏪ 回滚'}
                                                </button>
                                            )}
                                        </div>
                                        <div style={{ fontSize: '11px', color: '#8b949e' }}>
                                            {formatDateTime(v.deployedAt)}
                                            {v.note && <span style={{ marginLeft: '8px', color: '#d29922' }}>{v.note}</span>}
                                        </div>
                                        {v.sourceCodePreview && (
                                            <div style={{ fontSize: '10px', color: '#484f58', marginTop: '4px', fontFamily: "'Fira Code', monospace", whiteSpace: 'nowrap', overflow: 'hidden', textOverflow: 'ellipsis' }}>
                                                {v.sourceCodePreview}
                                            </div>
                                        )}
                                    </div>
                                ))}
                            </div>
                        </div>
                    )}

                    <div style={{ padding: '12px 16px', borderBottom: '1px solid #30363d', display: 'flex', alignItems: 'center', justifyContent: 'space-between' }}>
                        <h3 style={{ fontSize: '14px', fontWeight: 600 }}>实时日志</h3>
                        <button onClick={() => setLogs([])} style={{ fontSize: '12px', color: '#8b949e', background: 'none', border: 'none', cursor: 'pointer' }}>清除</button>
                    </div>

                    <div style={{ flex: 1, overflow: 'auto', padding: '8px 0' }}>
                        {logs.map((log, idx) => (
                            <div key={idx} style={{ padding: '4px 16px', fontFamily: "'Fira Code', 'Consolas', monospace", fontSize: '12px', lineHeight: 1.5, display: 'flex', gap: '8px' }}>
                                <span style={{ color: '#484f58', minWidth: '80px' }}>{formatTime(log.timestamp)}</span>
                                <span style={{ minWidth: '50px', color: getLogColor(log.level) }}>[{log.level}]</span>
                                <span style={{ color: log.message.includes('FUEL') || log.message.includes('TIMEOUT') ? '#f85149' : log.message.includes('State') || log.message.includes('version') ? '#8957e5' : '#c9d1d9' }}>
                                    {log.message}
                                </span>
                            </div>
                        ))}
                        <div ref={logsEndRef} />
                    </div>
                </div>
            </div>
        </div>
    );
};

const root = createRoot(document.getElementById('root')!);
root.render(<App />);
