from PyQt6.QtCore import QObject, pyqtSignal
from ovsvmlib import BaseWorker
from ovsvmlib.core import Message


class KafkaWorker(QObject):

    message_received = pyqtSignal(object)
    swarm_message_received = pyqtSignal(object)

    def __init__(self, server: str):
        super().__init__()
        self.running = True
        self._wrk = None
        self.server = server

    def run(self):
        self._wrk = BaseWorker()
        self._wrk.kafka_connect([self.server])

        def on_message(msg: Message):
            if not self.running:
                return

            print(f"\n[KAFKA TOPIC] {msg.topic}")

            if "swarms" in msg.topic:
                self.swarm_message_received.emit(msg)
            else:
                self.message_received.emit(msg)

        self._wrk.process_messages(
            ['replay.events', 'strongmotions', 'eew_events', 'replay.swarms'],
            on_data=on_message
        )

        print("KAFKA THREAD STOPPED")

    def stop(self):
        self.running = False

        if self._wrk is not None:
            try:
                self._wrk.stop_processing()
            except Exception as e:
                print(f"Errore chiusura worker: {e}")

        print("STOP KAFKA WORKER")
