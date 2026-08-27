#!/usr/bin/env python3
"""
BackupSync Web - веб-интерфейс для утилиты резервного копирования
"""

from flask import Flask, render_template, request, jsonify, Response, stream_with_context
from flask_cors import CORS
import json
import threading
import time
from pathlib import Path
from backup_core import BackupCore
import queue
import uuid

app = Flask(__name__)
CORS(app)

# Хранилище активных сессий бэкапа
backup_sessions = {}
# Очередь для Server-Sent Events
sse_queues = {}


class BackupSession:
    """Класс для управления сессией бэкапа"""

    def __init__(self, session_id, source_dir, backup_dir):
        self.session_id = session_id
        self.core = BackupCore(source_dir, backup_dir)
        self.core.set_callback(self.update_callback)
        self.thread = None
        self.status = {
            'is_running': False,
            'progress': 0,
            'message': 'Готов к запуску',
            'logs': [],
            'stats': {'copied': 0, 'updated': 0, 'deleted': 0, 'skipped': 0, 'errors': 0}
        }

    def update_callback(self, data):
        """Обновление статуса при получении данных от ядра"""
        self.status.update({
            'is_running': data.get('is_running', False),
            'progress': data.get('progress', 0),
            'message': data.get('message', ''),
            'logs': data.get('logs', []),
            'stats': data.get('stats', {'copied': 0, 'updated': 0, 'deleted': 0, 'skipped': 0, 'errors': 0})
        })

        # Отправка обновления через SSE
        session_id = self.session_id
        if session_id in sse_queues:
            try:
                sse_queues[session_id].put_nowait(json.dumps(self.status))
            except queue.Full:
                pass

    def start(self, incremental=False, delete=False):
        """Запуск бэкапа в отдельном потоке"""
        if self.thread and self.thread.is_alive():
            return {'error': 'Бэкап уже запущен'}

        self.status['logs'] = []
        self.status['stats'] = {'copied': 0, 'updated': 0, 'deleted': 0, 'skipped': 0, 'errors': 0}

        def run_backup():
            self.core.sync(incremental=incremental, delete=delete)

        self.thread = threading.Thread(target=run_backup)
        self.thread.daemon = True
        self.thread.start()

        return {'status': 'started'}

    def stop(self):
        """Остановка бэкапа"""
        self.core.stop()
        return {'status': 'stopped'}

    def get_status(self):
        """Получение текущего статуса"""
        return self.status


@app.route('/')
def index():
    """Главная страница"""
    return render_template('index.html')


@app.route('/api/sessions', methods=['POST'])
def create_session():
    """Создание новой сессии бэкапа"""
    data = request.json
    source_dir = data.get('source_dir')
    backup_dir = data.get('backup_dir')

    if not source_dir or not backup_dir:
        return jsonify({'error': 'Не указаны директории'}), 400

    session_id = str(uuid.uuid4())[:8]
    backup_sessions[session_id] = BackupSession(session_id, source_dir, backup_dir)
    sse_queues[session_id] = queue.Queue(maxsize=100)

    return jsonify({
        'session_id': session_id,
        'source_dir': source_dir,
        'backup_dir': backup_dir
    })


@app.route('/api/sessions/<session_id>/start', methods=['POST'])
def start_backup(session_id):
    """Запуск бэкапа"""
    session = backup_sessions.get(session_id)
    if not session:
        return jsonify({'error': 'Сессия не найдена'}), 404

    data = request.json or {}
    incremental = data.get('incremental', False)
    delete = data.get('delete', False)

    result = session.start(incremental=incremental, delete=delete)
    return jsonify(result)


@app.route('/api/sessions/<session_id>/stop', methods=['POST'])
def stop_backup(session_id):
    """Остановка бэкапа"""
    session = backup_sessions.get(session_id)
    if not session:
        return jsonify({'error': 'Сессия не найдена'}), 404

    result = session.stop()
    return jsonify(result)


@app.route('/api/sessions/<session_id>/status')
def get_status(session_id):
    """Получение статуса бэкапа"""
    session = backup_sessions.get(session_id)
    if not session:
        return jsonify({'error': 'Сессия не найдена'}), 404

    return jsonify(session.get_status())


@app.route('/api/sessions/<session_id>/logs')
def get_logs(session_id):
    """Получение логов"""
    session = backup_sessions.get(session_id)
    if not session:
        return jsonify({'error': 'Сессия не найдена'}), 404

    return jsonify({'logs': session.status.get('logs', [])})


@app.route('/api/sessions/<session_id>/stream')
def stream_events(session_id):
    """Server-Sent Events поток для обновлений в реальном времени"""
    session = backup_sessions.get(session_id)
    if not session:
        return jsonify({'error': 'Сессия не найдена'}), 404

    def generate():
        queue_obj = sse_queues.get(session_id)
        if not queue_obj:
            return

        try:
            while True:
                try:
                    # Отправка начального статуса
                    yield f"data: {json.dumps(session.get_status())}\n\n"

                    # Ожидание новых сообщений
                    data = queue_obj.get(timeout=30)
                    yield f"data: {data}\n\n"
                except queue.Empty:
                    # Heartbeat для поддержания соединения
                    yield f"data: {json.dumps({'heartbeat': True})}\n\n"
                except Exception as e:
                    print(f"SSE Error: {e}")
                    break
        except GeneratorExit:
            pass

    return Response(
        stream_with_context(generate()),
        mimetype='text/event-stream',
        headers={
            'Cache-Control': 'no-cache',
            'X-Accel-Buffering': 'no'
        }
    )


@app.route('/api/sessions/<session_id>', methods=['DELETE'])
def delete_session(session_id):
    """Удаление сессии"""
    if session_id in backup_sessions:
        # Остановка бэкапа если запущен
        session = backup_sessions[session_id]
        if session.status.get('is_running'):
            session.stop()

        del backup_sessions[session_id]
        if session_id in sse_queues:
            del sse_queues[session_id]
        return jsonify({'status': 'deleted'})

    return jsonify({'error': 'Сессия не найдена'}), 404


@app.route('/api/directories', methods=['POST'])
def list_directory():
    """Список содержимого директории для выбора пути"""
    data = request.json
    path = data.get('path', '')

    if not path:
        return jsonify({'error': 'Путь не указан'}), 400

    try:
        dir_path = Path(path)
        if not dir_path.exists():
            return jsonify({'error': 'Директория не существует'}), 404

        items = []
        for item in dir_path.iterdir():
            items.append({
                'name': item.name,
                'path': str(item),
                'is_dir': item.is_dir(),
                'size': item.stat().st_size if item.is_file() else 0
            })

        return jsonify({
            'current_path': str(dir_path),
            'items': sorted(items, key=lambda x: (not x['is_dir'], x['name'].lower()))
        })
    except Exception as e:
        return jsonify({'error': str(e)}), 500


if __name__ == '__main__':
    app.run(debug=True, host='0.0.0.0', port=5000, threaded=True)