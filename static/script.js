class BackupSyncApp {
    constructor() {
        this.sessionId = null;
        this.eventSource = null;
        this.isRunning = false;

        this.elements = {
            sourceDir: document.getElementById('sourceDir'),
            backupDir: document.getElementById('backupDir'),
            incremental: document.getElementById('incremental'),
            deleteFiles: document.getElementById('deleteFiles'),
            startBtn: document.getElementById('startBtn'),
            stopBtn: document.getElementById('stopBtn'),
            clearBtn: document.getElementById('clearBtn'),
            progressFill: document.getElementById('progressFill'),
            progressPercent: document.getElementById('progressPercent'),
            progressLabel: document.getElementById('progressLabel'),
            statusText: document.getElementById('statusText'),
            statusIndicator: document.querySelector('.dot'),
            logContainer: document.getElementById('logContainer'),
            logCount: document.getElementById('logCount'),
            statCopied: document.getElementById('statCopied'),
            statUpdated: document.getElementById('statUpdated'),
            statDeleted: document.getElementById('statDeleted'),
            statSkipped: document.getElementById('statSkipped'),
            statErrors: document.getElementById('statErrors')
        };

        this.init();
    }

    init() {
        // Привязка событий
        this.elements.startBtn.addEventListener('click', () => this.startBackup());
        this.elements.stopBtn.addEventListener('click', () => this.stopBackup());
        this.elements.clearBtn.addEventListener('click', () => this.clearLog());

        // Обзор директорий
        document.querySelectorAll('.browse-btn').forEach(btn => {
            btn.addEventListener('click', () => this.browseDirectory(btn.dataset.target));
        });

        // Автоматическое создание сессии при загрузке
        this.createSession();

        console.log('BackupSync App initialized');
    }

    async createSession() {
        try {
            const response = await fetch('/api/sessions', {
                method: 'POST',
                headers: {'Content-Type': 'application/json'},
                body: JSON.stringify({
                    source_dir: this.elements.sourceDir.value || 'C:\\Users\\Public\\Documents',
                    backup_dir: this.elements.backupDir.value || 'D:\\Backup'
                })
            });

            const data = await response.json();
            if (data.session_id) {
                this.sessionId = data.session_id;
                this.connectSSE();
                this.updateStatus('Сессия создана', 'idle');
                console.log('Session created:', this.sessionId);
            }
        } catch (error) {
            console.error('Error creating session:', error);
            this.addLog('Ошибка создания сессии: ' + error.message, 'ERROR');
        }
    }

    connectSSE() {
        if (this.eventSource) {
            this.eventSource.close();
        }

        this.eventSource = new EventSource(`/api/sessions/${this.sessionId}/stream`);

        this.eventSource.onmessage = (event) => {
            try {
                const data = JSON.parse(event.data);
                this.updateUI(data);
            } catch (e) {
                console.error('SSE parse error:', e);
            }
        };

        this.eventSource.onerror = (event) => {
            console.error('SSE error:', event);
            // Попытка переподключения через 3 секунды
            setTimeout(() => this.connectSSE(), 3000);
        };
    }

    updateUI(data) {
        if (data.heartbeat) return;

        // Обновление прогресса
        if (data.progress !== undefined) {
            this.elements.progressFill.style.width = data.progress + '%';
            this.elements.progressPercent.textContent = data.progress + '%';
        }

        // Обновление статуса
        if (data.is_running !== undefined) {
            this.isRunning = data.is_running;
            this.elements.startBtn.disabled = this.isRunning;
            this.elements.stopBtn.disabled = !this.isRunning;

            if (this.isRunning) {
                this.updateStatus('Выполняется...', 'running');
            } else if (data.progress === 100) {
                this.updateStatus('Завершено', 'idle');
            } else if (data.progress > 0) {
                this.updateStatus('Остановлено', 'stopped');
            }
        }

        // Обновление статистики
        if (data.stats) {
            this.elements.statCopied.textContent = data.stats.copied || 0;
            this.elements.statUpdated.textContent = data.stats.updated || 0;
            this.elements.statDeleted.textContent = data.stats.deleted || 0;
            this.elements.statSkipped.textContent = data.stats.skipped || 0;
            this.elements.statErrors.textContent = data.stats.errors || 0;
        }

        // Обновление логов
        if (data.logs) {
            this.renderLogs(data.logs);
        }

        // Сообщение
        if (data.message) {
            this.elements.progressLabel.textContent = data.message;
        }
    }

    renderLogs(logs) {
        if (logs.length === 0) {
            this.elements.logContainer.innerHTML = '<div class="log-empty">Ожидание операций...</div>';
            this.elements.logCount.textContent = '0 записей';
            return;
        }

        let html = '';
        logs.forEach(log => {
            const levelMatch = log.match(/\[(INFO|SUCCESS|WARNING|ERROR)\]/);
            const level = levelMatch ? levelMatch[1] : 'INFO';
            html += `<div class="log-entry"><span class="timestamp">${log.substring(1, 20)}</span><span class="level-${level}">${log}</span></div>`;
        });

        this.elements.logContainer.innerHTML = html;
        this.elements.logContainer.scrollTop = this.elements.logContainer.scrollHeight;
        this.elements.logCount.textContent = logs.length + ' записей';
    }

    addLog(message, level = 'INFO') {
        const timestamp = new Date().toISOString().replace('T', ' ').substring(0, 19);
        const logEntry = `[${timestamp}] [${level}] ${message}`;
        this.renderLogs([...this.getCurrentLogs(), logEntry]);
    }

    getCurrentLogs() {
        const entries = this.elements.logContainer.querySelectorAll('.log-entry');
        return Array.from(entries).map(el => el.textContent.trim());
    }

    updateStatus(text, state) {
        this.elements.statusText.textContent = text;
        this.elements.statusIndicator.className = 'dot ' + state;
    }

    async startBackup() {
        if (!this.sessionId) {
            await this.createSession();
        }

        try {
            const response = await fetch(`/api/sessions/${this.sessionId}/start`, {
                method: 'POST',
                headers: {'Content-Type': 'application/json'},
                body: JSON.stringify({
                    incremental: this.elements.incremental.checked,
                    delete: this.elements.deleteFiles.checked
                })
            });

            const data = await response.json();
            if (data.status === 'started') {
                this.updateStatus('Запуск...', 'running');
                this.elements.startBtn.disabled = true;
                this.elements.stopBtn.disabled = false;
            }
        } catch (error) {
            console.error('Error starting backup:', error);
            this.addLog('Ошибка запуска: ' + error.message, 'ERROR');
        }
    }

    async stopBackup() {
        if (!this.sessionId) return;

        try {
            const response = await fetch(`/api/sessions/${this.sessionId}/stop`, {
                method: 'POST'
            });

            const data = await response.json();
            if (data.status === 'stopped') {
                this.updateStatus('Остановка...', 'stopped');
                this.elements.startBtn.disabled = false;
                this.elements.stopBtn.disabled = true;
                this.addLog('Операция остановлена пользователем', 'WARNING');
            }
        } catch (error) {
            console.error('Error stopping backup:', error);
        }
    }

    clearLog() {
        this.elements.logContainer.innerHTML = '<div class="log-empty">Ожидание операций...</div>';
        this.elements.logCount.textContent = '0 записей';
    }

    async browseDirectory(target) {
        const input = document.getElementById(target);
        // Простая имитация выбора директории
        // В реальном приложении можно использовать File System Access API или диалог
        const path = prompt('Введите путь к директории:', input.value || 'C:\\');
        if (path) {
            input.value = path;
            // Обновление сессии с новыми путями
            if (this.sessionId) {
                // Пересоздаем сессию с новыми путями
                await this.createSession();
            }
        }
    }
}

// Инициализация приложения
document.addEventListener('DOMContentLoaded', () => {
    const app = new BackupSyncApp();
});