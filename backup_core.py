#!/usr/bin/env python3
"""
BackupSync Core - ядро утилиты для резервного копирования
"""

import os
import shutil
import hashlib
import json
import datetime
from pathlib import Path
from typing import Dict, Optional, Callable
import threading
import time


class BackupCore:
    """Основной класс для управления резервным копированием"""

    def __init__(self, source_dir: str, backup_dir: str):
        """
        Инициализация утилиты

        Args:
            source_dir: Путь к исходной директории
            backup_dir: Путь к директории для бэкапов
        """
        self.source_dir = Path(source_dir).resolve()
        self.backup_dir = Path(backup_dir).resolve()
        self.state_file = self.backup_dir / '.backup_state.json'
        self.is_running = False
        self.progress = 0
        self.total_files = 0
        self.processed_files = 0
        self.status_message = ""
        self.logs = []
        self.stats = {
            'copied': 0,
            'updated': 0,
            'deleted': 0,
            'skipped': 0,
            'errors': 0
        }
        self.callback = None

    def set_callback(self, callback: Callable):
        """Установка функции обратного вызова для обновления статуса"""
        self.callback = callback

    def _update_status(self, message: str, level: str = 'INFO'):
        """Обновление статуса и лога"""
        timestamp = datetime.datetime.now().strftime('%Y-%m-%d %H:%M:%S')
        log_entry = f"[{timestamp}] [{level}] {message}"
        self.logs.append(log_entry)

        # Ограничиваем размер лога
        if len(self.logs) > 1000:
            self.logs = self.logs[-1000:]

        self.status_message = message

        if self.callback:
            self.callback({
                'message': message,
                'level': level,
                'logs': self.logs,
                'progress': self.progress,
                'stats': self.stats,
                'is_running': self.is_running
            })

    def _get_file_hash(self, file_path: Path, chunk_size: int = 8192) -> str:
        """Вычисление MD5-хеша файла"""
        hash_md5 = hashlib.md5()
        try:
            with open(file_path, 'rb') as f:
                for chunk in iter(lambda: f.read(chunk_size), b''):
                    hash_md5.update(chunk)
            return hash_md5.hexdigest()
        except Exception:
            return ''

    def _scan_directory(self, directory: Path) -> Dict[str, Dict]:
        """Сканирование директории и сбор информации о файлах"""
        file_info = {}
        files_list = []

        for root, _, files in os.walk(directory):
            root_path = Path(root)
            for file in files:
                files_list.append(root_path / file)

        self.total_files = len(files_list)
        self.processed_files = 0

        for file_path in files_list:
            rel_path = file_path.relative_to(directory)
            try:
                stat = file_path.stat()
                file_info[str(rel_path)] = {
                    'size': stat.st_size,
                    'mtime': stat.st_mtime,
                    'hash': self._get_file_hash(file_path) if stat.st_size > 0 else 'empty'
                }
            except Exception as e:
                self._update_status(f"Ошибка сканирования {file_path}: {e}", 'ERROR')
                self.stats['errors'] += 1

            self.processed_files += 1
            self.progress = int((self.processed_files / self.total_files) * 100) if self.total_files > 0 else 0

        return file_info

    def _load_state(self) -> Dict:
        """Загрузка состояния из файла"""
        if self.state_file.exists():
            try:
                with open(self.state_file, 'r', encoding='utf-8') as f:
                    return json.load(f)
            except Exception:
                return {}
        return {}

    def _save_state(self, state: Dict):
        """Сохранение состояния в файл"""
        try:
            self.state_file.parent.mkdir(parents=True, exist_ok=True)
            with open(self.state_file, 'w', encoding='utf-8') as f:
                json.dump(state, f, indent=2, ensure_ascii=False)
        except Exception as e:
            self._update_status(f"Ошибка сохранения состояния: {e}", 'ERROR')

    def sync(self, incremental: bool = False, delete: bool = False):
        """
        Основной метод синхронизации

        Args:
            incremental: Использовать инкрементальный режим
            delete: Удалять файлы в бэкапе, которых нет в источнике
        """
        self.is_running = True
        self.stats = {'copied': 0, 'updated': 0, 'deleted': 0, 'skipped': 0, 'errors': 0}
        self.logs = []
        self.progress = 0

        try:
            self._update_status(f"Запуск синхронизации: {self.source_dir} -> {self.backup_dir}", 'INFO')

            # Проверка существования исходной директории
            if not self.source_dir.exists():
                raise ValueError(f"Исходная директория не найдена: {self.source_dir}")

            # Создание директории для бэкапа
            self.backup_dir.mkdir(parents=True, exist_ok=True)

            # Сканирование исходной директории
            self._update_status("Сканирование исходной директории...", 'INFO')
            source_files = self._scan_directory(self.source_dir)

            # Загрузка состояния для инкрементального режима
            state = self._load_state() if incremental else {}

            # Подготовка к копированию
            self._update_status("Сравнение и копирование файлов...", 'INFO')
            backup_files = set()
            files_to_process = list(source_files.items())
            total_to_process = len(files_to_process)

            for idx, (rel_path, file_info) in enumerate(files_to_process):
                if not self.is_running:
                    self._update_status("Операция прервана пользователем", 'WARNING')
                    break

                backup_path = self.backup_dir / rel_path
                backup_files.add(rel_path)

                # Проверка, нужно ли копировать файл
                need_copy = False
                reason = ""

                if not backup_path.exists():
                    need_copy = True
                    reason = "новый файл"
                elif incremental and rel_path in state:
                    saved_state = state.get(rel_path, {})
                    if (file_info['size'] != saved_state.get('size') or
                            file_info['mtime'] != saved_state.get('mtime') or
                            file_info['hash'] != saved_state.get('hash')):
                        need_copy = True
                        reason = "файл изменен"
                elif not incremental:
                    backup_hash = self._get_file_hash(backup_path)
                    if file_info['hash'] != backup_hash:
                        need_copy = True
                        reason = "хеш не совпадает"

                if need_copy:
                    try:
                        backup_path.parent.mkdir(parents=True, exist_ok=True)
                        shutil.copy2(self.source_dir / rel_path, backup_path)
                        if not backup_path.exists():
                            self.stats['copied'] += 1
                        else:
                            self.stats['updated'] += 1
                        self._update_status(f"✓ {rel_path} ({reason})", 'SUCCESS')
                    except Exception as e:
                        self._update_status(f"Ошибка копирования {rel_path}: {e}", 'ERROR')
                        self.stats['errors'] += 1
                else:
                    self.stats['skipped'] += 1

                # Обновление прогресса
                self.progress = int(((idx + 1) / total_to_process) * 100) if total_to_process > 0 else 0

            # Удаление файлов, которых нет в источнике (если включено)
            if delete and self.is_running:
                self._update_status("Проверка файлов для удаления...", 'INFO')
                for root, _, files in os.walk(self.backup_dir):
                    root_path = Path(root)
                    for file in files:
                        rel_path = str(root_path.relative_to(self.backup_dir) / file)
                        if rel_path not in source_files and rel_path not in backup_files:
                            file_path = root_path / file
                            try:
                                file_path.unlink()
                                self.stats['deleted'] += 1
                                self._update_status(f"Удален: {rel_path}", 'WARNING')
                            except Exception as e:
                                self._update_status(f"Ошибка удаления {rel_path}: {e}", 'ERROR')
                                self.stats['errors'] += 1

                # Удаление пустых директорий
                for root, dirs, _ in os.walk(self.backup_dir, topdown=False):
                    root_path = Path(root)
                    if root_path != self.backup_dir and not any(root_path.iterdir()):
                        try:
                            root_path.rmdir()
                        except Exception:
                            pass

            # Сохранение нового состояния
            if incremental and self.is_running:
                self._save_state(source_files)

            if self.is_running:
                self._update_status("Синхронизация завершена успешно!", 'SUCCESS')
                self.progress = 100

        except Exception as e:
            self._update_status(f"Критическая ошибка: {e}", 'ERROR')
        finally:
            self.is_running = False
            if self.callback:
                self.callback({
                    'is_running': False,
                    'progress': self.progress,
                    'stats': self.stats,
                    'logs': self.logs,
                    'message': 'Завершено'
                })

    def stop(self):
        """Остановка текущей операции"""
        self.is_running = False
        self._update_status("Остановка операции...", 'WARNING')