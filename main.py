"""
Продвинутый криптовалютный скринер с системой анализа качества торговых сигналов
Точка входа приложения с graceful shutdown и мониторингом
"""

import asyncio
import signal
import sys
from pathlib import Path

# Добавляем корневую директорию проекта в Python path
sys.path.insert(0, str(Path(__file__).parent))

from config.settings import Settings
from utils.logger import setup_logger
from screener.core import CryptoScreener
from notifications.telegram_bot import TelegramBot
from api.binance_client import BinanceClient
from screener.quality_monitor import QualityMonitor
from screener.performance import PerformanceMonitor

logger = setup_logger(__name__)

class CryptoScreenerApp:
    """Главный класс приложения с управлением жизненным циклом"""
    
    def __init__(self):
        self.settings = Settings()
        self.running = False
        self.tasks = []
        
        # Инициализация компонентов
        self.binance_client = None
        self.screener = None
        self.telegram_bot = None
        self.quality_monitor = None
        self.performance_monitor = None
        
    async def initialize(self):
        """Инициализация всех компонентов системы"""
        try:
            logger.info("🚀 Инициализация Crypto Screener Pro...")
            
            # Валидация настроек
            if not self.settings.validate():
                logger.error("❌ Ошибка валидации настроек")
                return False
                
            # Инициализация клиентов
            self.binance_client = BinanceClient(
                api_key=self.settings.BINANCE_API_KEY,
                secret_key=self.settings.BINANCE_SECRET_KEY
            )
            
            # Проверка подключения к Binance
            if not await self.binance_client.test_connection():
                logger.error("❌ Не удалось подключиться к Binance API")
                return False
                
            # Инициализация мониторов
            self.quality_monitor = QualityMonitor()
            self.performance_monitor = PerformanceMonitor()
            
            # Инициализация скринера
            self.screener = CryptoScreener(
                binance_client=self.binance_client,
                quality_monitor=self.quality_monitor,
                performance_monitor=self.performance_monitor,
                settings=self.settings
            )
            
            # Инициализация Telegram бота
            self.telegram_bot = TelegramBot(
                token=self.settings.TELEGRAM_BOT_TOKEN,
                chat_id=self.settings.TELEGRAM_CHAT_ID,
                screener=self.screener,
                quality_monitor=self.quality_monitor,
                performance_monitor=self.performance_monitor
            )
            
            logger.info("✅ Все компоненты успешно инициализированы")
            return True
            
        except Exception as e:
            logger.error(f"❌ Ошибка инициализации: {e}")
            return False
    
    async def start_services(self):
        """Запуск всех сервисов"""
        try:
            logger.info("🟢 Запуск сервисов...")
            
            # Запуск Telegram бота
            bot_task = asyncio.create_task(
                self.telegram_bot.start(),
                name="telegram_bot"
            )
            self.tasks.append(bot_task)
            
            # Запуск основного цикла скринера
            screener_task = asyncio.create_task(
                self.screener.run(),
                name="screener"
            )
            self.tasks.append(screener_task)
            
            # Запуск мониторинга качества
            quality_task = asyncio.create_task(
                self.quality_monitor.run(),
                name="quality_monitor"
            )
            self.tasks.append(quality_task)
            
            # Запуск мониторинга производительности
            performance_task = asyncio.create_task(
                self.performance_monitor.run(),
                name="performance_monitor"
            )
            self.tasks.append(performance_task)
            
            self.running = True
            logger.info("✅ Все сервисы запущены")
            
            # Отправка уведомления о запуске
            await self.telegram_bot.send_startup_notification()
            
        except Exception as e:
            logger.error(f"❌ Ошибка запуска сервисов: {e}")
            await self.shutdown()
    
    async def shutdown(self):
        """Graceful shutdown всех сервисов"""
        if not self.running:
            return
            
        logger.info("🔴 Начало graceful shutdown...")
        self.running = False
        
        try:
            # Отправка уведомления о завершении работы
            if self.telegram_bot:
                await self.telegram_bot.send_shutdown_notification()
            
            # Отмена всех задач
            for task in self.tasks:
                if not task.done():
                    task.cancel()
                    try:
                        await task
                    except asyncio.CancelledError:
                        pass
                    except Exception as e:
                        logger.error(f"Ошибка при завершении задачи {task.get_name()}: {e}")
            
            # Сохранение состояния
            if self.quality_monitor:
                await self.quality_monitor.save_state()
                
            if self.performance_monitor:
                await self.performance_monitor.save_state()
            
            # Закрытие соединений
            if self.binance_client:
                await self.binance_client.close()
                
            if self.telegram_bot:
                await self.telegram_bot.stop()
            
            logger.info("✅ Graceful shutdown завершен")
            
        except Exception as e:
            logger.error(f"❌ Ошибка при shutdown: {e}")
    
    def setup_signal_handlers(self):
        """Настройка обработчиков сигналов для graceful shutdown"""
        def signal_handler(signum, frame):
            logger.info(f"Получен сигнал {signum}, начинаем shutdown...")
            asyncio.create_task(self.shutdown())
        
        signal.signal(signal.SIGINT, signal_handler)
        signal.signal(signal.SIGTERM, signal_handler)
    
    async def health_check(self):
        """Мониторинг здоровья системы и автоматический перезапуск при необходимости"""
        while self.running:
            try:
                # Проверка состояния задач
                dead_tasks = [task for task in self.tasks if task.done() and not task.cancelled()]
                
                if dead_tasks:
                    logger.warning(f"Обнаружены завершенные задачи: {[task.get_name() for task in dead_tasks]}")
                    
                    # Попытка перезапуска критических сервисов
                    for task in dead_tasks:
                        try:
                            if task.get_name() == "screener":
                                logger.info("Перезапуск скринера...")
                                new_task = asyncio.create_task(
                                    self.screener.run(),
                                    name="screener"
                                )
                                self.tasks.append(new_task)
                                
                            elif task.get_name() == "telegram_bot":
                                logger.info("Перезапуск Telegram бота...")
                                new_task = asyncio.create_task(
                                    self.telegram_bot.start(),
                                    name="telegram_bot"
                                )
                                self.tasks.append(new_task)
                                
                        except Exception as e:
                            logger.error(f"Ошибка перезапуска {task.get_name()}: {e}")
                    
                    # Удаление завершенных задач
                    self.tasks = [task for task in self.tasks if not task.done()]
                
                # Проверка подключения к API
                if not await self.binance_client.test_connection():
                    logger.warning("Потеряно соединение с Binance API")
                    await asyncio.sleep(30)  # Ожидание перед повторной проверкой
                
                await asyncio.sleep(10)  # Проверка каждые 10 секунд
                
            except Exception as e:
                logger.error(f"Ошибка в health_check: {e}")
                await asyncio.sleep(30)
    
    async def run(self):
        """Основной метод запуска приложения"""
        try:
            # Инициализация
            if not await self.initialize():
                logger.error("❌ Не удалось инициализировать приложение")
                return
            
            # Настройка обработчиков сигналов
            self.setup_signal_handlers()
            
            # Запуск сервисов
            await self.start_services()
            
            # Запуск health check
            health_task = asyncio.create_task(
                self.health_check(),
                name="health_check"
            )
            self.tasks.append(health_task)
            
            # Ожидание завершения всех задач или сигнала остановки
            try:
                await asyncio.gather(*self.tasks, return_exceptions=True)
            except KeyboardInterrupt:
                logger.info("Получен сигнал прерывания от пользователя")
            finally:
                await self.shutdown()
                
        except Exception as e:
            logger.error(f"❌ Критическая ошибка в приложении: {e}")
            await self.shutdown()

async def main():
    """Точка входа"""
    app = CryptoScreenerApp()
    await app.run()

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\n👋 Пока!")
    except Exception as e:
        print(f"❌ Критическая ошибка: {e}")
        sys.exit(1)