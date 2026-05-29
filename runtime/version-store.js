const { Level } = require('level');
const path = require('path');
const EventEmitter = require('events');

class VersionStore extends EventEmitter {
    constructor(dbPath) {
        super();
        this.dbPath = dbPath || path.join(process.cwd(), 'data', 'versions');
        this.db = null;
    }

    async init() {
        this.db = new Level(this.dbPath, { valueEncoding: 'json' });
        await this.db.open();
    }

    _versionKey(moduleId, version) {
        return `version:${moduleId}:${version}`;
    }

    _moduleMetaKey(moduleId) {
        return `meta:${moduleId}`;
    }

    _stateKey(moduleId) {
        return `state:${moduleId}`;
    }

    async saveVersion(moduleId, wasmBase64, sourceCode, metadata = {}) {
        const metaKey = this._moduleMetaKey(moduleId);
        let meta;
        try {
            meta = await this.db.get(metaKey);
        } catch {
            meta = { currentVersion: 0, versions: [] };
        }

        const newVersion = meta.currentVersion + 1;
        const versionEntry = {
            version: newVersion,
            moduleId,
            wasmBase64,
            sourceCode,
            deployedAt: Date.now(),
            status: 'active',
            fuelLimit: metadata.fuelLimit,
            note: metadata.note || '',
            deployedBy: metadata.deployedBy || 'user'
        };

        await this.db.put(this._versionKey(moduleId, newVersion), versionEntry);

        meta.currentVersion = newVersion;
        meta.versions.push(newVersion);
        meta.lastDeployedAt = Date.now();

        await this.db.put(metaKey, meta);

        this.emit('versionSaved', { moduleId, version: newVersion });

        return newVersion;
    }

    async getVersion(moduleId, version) {
        try {
            return await this.db.get(this._versionKey(moduleId, version));
        } catch {
            return null;
        }
    }

    async getLatestVersion(moduleId) {
        try {
            const meta = await this.db.get(this._moduleMetaKey(moduleId));
            return await this.getVersion(moduleId, meta.currentVersion);
        } catch {
            return null;
        }
    }

    async getVersionHistory(moduleId) {
        const history = [];
        try {
            const meta = await this.db.get(this._moduleMetaKey(moduleId));
            for (const v of meta.versions) {
                const entry = await this.getVersion(moduleId, v);
                if (entry) {
                    history.push({
                        version: entry.version,
                        deployedAt: entry.deployedAt,
                        status: entry.status,
                        note: entry.note,
                        sourceCodePreview: entry.sourceCode
                            ? entry.sourceCode.substring(0, 200)
                            : null,
                        fuelLimit: entry.fuelLimit
                    });
                }
            }
        } catch {}
        return history;
    }

    async rollback(moduleId, targetVersion) {
        const target = await this.getVersion(moduleId, targetVersion);
        if (!target) {
            throw new Error(`Version ${targetVersion} not found for module "${moduleId}"`);
        }

        const metaKey = this._moduleMetaKey(moduleId);
        let meta;
        try {
            meta = await this.db.get(metaKey);
        } catch {
            throw new Error(`Module "${moduleId}" not found`);
        }

        const allVersions = await this.getVersionHistory(moduleId);
        for (const v of allVersions) {
            if (v.version > targetVersion) {
                const entry = await this.getVersion(moduleId, v.version);
                if (entry) {
                    entry.status = 'rolled-back';
                    await this.db.put(this._versionKey(moduleId, v.version), entry);
                }
            }
        }

        target.status = 'active';
        target.rolledBackAt = Date.now();
        target.rollbackReason = `Rolled back from v${meta.currentVersion}`;
        await this.db.put(this._versionKey(moduleId, targetVersion), target);

        meta.currentVersion = targetVersion;
        await this.db.put(metaKey, meta);

        this.emit('rollback', { moduleId, fromVersion: meta.currentVersion, toVersion: targetVersion });

        return target;
    }

    async saveState(moduleId, state) {
        await this.db.put(this._stateKey(moduleId), {
            moduleId,
            state,
            savedAt: Date.now()
        });
    }

    async loadState(moduleId) {
        try {
            const record = await this.db.get(this._stateKey(moduleId));
            return record.state;
        } catch {
            return null;
        }
    }

    async deleteState(moduleId) {
        try {
            await this.db.del(this._stateKey(moduleId));
        } catch {}
    }

    async getAllModuleIds() {
        const ids = new Set();
        for await (const key of this.db.keys()) {
            if (key.startsWith('meta:')) {
                ids.add(key.substring(5));
            }
        }
        return Array.from(ids);
    }

    async close() {
        if (this.db) {
            await this.db.close();
        }
    }
}

module.exports = VersionStore;
