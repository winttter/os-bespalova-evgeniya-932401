#include <iostream>
#include <string>
#include <thread>
#include <mutex>
#include <condition_variable>
#include <chrono>

class Event {
public:
    int id;
    std::string message;
    Event(int id) : id(id), message("Данные события " + std::to_string(id)) {}
};

class Monitor {
private:
    std::mutex mutex;
    std::condition_variable conditionalVariable;
    bool ready = false; 
    bool stopping = false; 
    Event* data = nullptr;

public:
    void provide(Event* new_event) {
        std::unique_lock<std::mutex> lock(mutex);

        conditionalVariable.wait(lock, [this]() { return !ready || stopping; });

        if (stopping) {
            delete new_event;
            return;
        }

        data = new_event;
        ready = true;
        
        std::cout << "[Поставщик] Создано и отправлено событие №" << data->id << " " << data->message << std::endl;

        conditionalVariable.notify_one();
    }

    Event* consume() {
        std::unique_lock<std::mutex> lock(mutex);

        while (!ready && !stopping) {
            conditionalVariable.wait(lock); 
        }

        if (stopping && !ready) {
            return nullptr; 
        }

        Event* extracted_event = data;
        data = nullptr;
        ready = false;
        
        conditionalVariable.notify_one(); 
        
        return extracted_event;
    }

    void stop() {
        std::unique_lock<std::mutex> lock(mutex);
        stopping = true;
        conditionalVariable.notify_all(); 
    }
};

void producer_task(Monitor& monitor, int events_count) {
    for (int i = 1; i <= events_count; ++i) {
        std::this_thread::sleep_for(std::chrono::seconds(1));
        
        Event* e = new Event(i);
        monitor.provide(e);
    }
    
    std::cout << "[Поставщик] Завершил генерацию событий." << std::endl;
    monitor.stop();
}

void consumer_task(Monitor& monitor) {
    while (true) {
        Event* e = monitor.consume();
        
        if (e == nullptr) {
            std::cout << "[Потребитель] Завершил обработку." << std::endl;
            break;
        }

        std::cout << "[Потребитель] Получено и обработано событие №" << e->id << " " << e->message << std::endl;
        
        delete e; 
    }
}

int main() {
    Monitor monitor;
    int events_count = 7;

    std::cout << "Старт программы..." << std::endl;

    std::thread prod(producer_task, std::ref(monitor), events_count);
    std::thread cons(consumer_task, std::ref(monitor));

    prod.join();
    cons.join();

    std::cout << "Программа успешно завершена." << std::endl;
    return 0;
}