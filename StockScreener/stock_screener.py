import concurrent.futures
from collections import UserDict
from futu import *
import logging
import logging.handlers
import os
import queue
import random
import sys
import threading
import time


# Configuration
# for Log File Writer
LOG_FILE_FOLDER = "./logs/"
LOG_RECORD_QUEUE_SIZE = -1  # -1 means unlimited

# for Consumer Workers
NUM_CONSUMER_WORKERS = 4  # - (Not use) Number of consumer worker threads
QUEUE_SIZE_IN_CONSUMER_WORKER = 1000

# for Futu OpenD Gateway
OPEND_HOST = "127.0.0.1"
OPEND_PORT = 11111
MARKET_TO_TRADE = Market.US  # Market.HK, Market.US
STOCK_SCREENER_RUN_INTERVAL = 3.0  # in Seconds, 每 30 秒内最多请求 10 次条件选股接口


# implement non-blocking, thread-safe and buffered logging
def setup_queued_logger(log_file: str = "app.log") -> tuple[logging.Logger, logging.handlers.QueueListener]:
    # 1. Create a thread-safe queue (optionally set maxsize to prevent unbounded memory growth)
    log_queue: queue.Queue[logging.LogRecord] = queue.Queue(maxsize=LOG_RECORD_QUEUE_SIZE)

    # 2. Configure the actual file handler (runs exclusively in the background listener thread)
    file_handler = logging.handlers.RotatingFileHandler(
        LOG_FILE_FOLDER + log_file, maxBytes=10 * 1024 * 1024, backupCount=5, encoding="utf-8"
    )
    formatter = logging.Formatter(
        "%(asctime)s [%(levelname)s] [%(threadName)s] %(message)s"
    )
    file_handler.setFormatter(formatter)

    # 3. Create the listener to consume from the queue and write to the file handler
    listener = logging.handlers.QueueListener(
        log_queue, file_handler, respect_handler_level=True
    )

    # 4. Attach QueueHandler to the logger so worker threads only push to memory
    #logger = logging.getLogger("ThreadedAppLogger")
    logger = logging.getLogger(log_file)
    logger.setLevel(logging.DEBUG)
    logger.addHandler(logging.handlers.QueueHandler(log_queue))
    logger.propagate = False

    return logger, listener


class ThreadSafeDict(UserDict):
    def __init__(self, *args, **kwargs):
        # Initialize the reentrant lock first
        self._lock = threading.RLock()
        with self._lock:
            super().__init__(*args, **kwargs)

    # --- Write Operations (Locked) ---
    def __setitem__(self, key, value):
        with self._lock:
            super().__setitem__(key, value)

    def __delitem__(self, key):
        with self._lock:
            super().__delitem__(key)

    def clear(self):
        with self._lock:
            super().clear()

    def update(self, *args, **kwargs):
        with self._lock:
            super().update(*args, **kwargs)

    def setdefault(self, key, default=None):
        with self._lock:
            return super().setdefault(key, default)

    def pop(self, key, *args):
        with self._lock:
            return super().pop(key, *args)

    def popitem(self):
        with self._lock:
            return super().popitem()

    # --- Read & Iteration Operations (Locked Snapshots) ---
    def __getitem__(self, key):
        with self._lock:
            return super().__getitem__(key)

    def __contains__(self, key):
        with self._lock:
            return super().__contains__(key)

    def __len__(self):
        with self._lock:
            return super().__len__()

    def keys(self):
        """Returns a snapshot list of keys to prevent iteration crashes."""
        with self._lock:
            return list(self.data.keys())

    def values(self):
        """Returns a snapshot list of values to ensure thread safety during iteration."""
        with self._lock:
            return list(self.data.values())

    def items(self):
        """Returns a snapshot list of key-value tuples."""
        with self._lock:
            return list(self.data.items())

    def copy(self):
        with self._lock:
            return self.__class__(self.data)

    def __iter__(self):
        """Allows safe loops directly over the dictionary (e.g., for k in safe_dict)."""
        with self._lock:
            # Yield from a static tuple snapshot to allow context switching during loops
            return iter(tuple(self.data.keys()))

    def __repr__(self):
        with self._lock:
            return super().__repr__()


# This thread pool is shared with producer thread, Futu Async callback thread, and consumer worker threads,
# so we need to ensure thread-safety
# dict[str, ConsumerWorkerThread]()
consumer_worker_threadpool = ThreadSafeDict()


class ConsumerWorkerThread(threading.Thread):
    def __init__(self, stock_code: str, quote_ctx : OpenContextBase, stop_event: threading.Event):
        # Crucial: Initialize the base Thread class
        super().__init__()
        self.thread_id = stock_code
        self.quote_ctx = quote_ctx
        self.stop_event = stop_event

        self.data_queue = queue.Queue(maxsize=QUEUE_SIZE_IN_CONSUMER_WORKER)

        # Start the Log File Writer (for Consumer Worker Thread)
        self.logger_consumer_thread, self.listener_consumer_thread = setup_queued_logger(f"app_consumer-{self.thread_id}.log")
        self.listener_consumer_thread.start()

    def insert_stock_data(self, stock_data: DataFrame):
        #self.logger_consumer_thread.info("Inserting stock data.")
        
        try:
            # Block briefly if full, timeout allows checking stop_event
            self.data_queue.put(stock_data, timeout=1.0)
            self.logger_consumer_thread.info(f"Queued: {stock_data.iloc[0]['code']}")
        except queue.Full:
            self.logger_consumer_thread.warning("Queue full, waiting...")
    
    def run(self):
        self.logger_consumer_thread.info("Started.")

        while not self.stop_event.is_set() or not self.data_queue.empty():
            try:
                # Get a stock data from the queue
                stock_data = self.data_queue.get(timeout=1.0)
            except queue.Empty:
                continue
            
            self.logger_consumer_thread.info(f"Processing - \
code: {stock_data.iloc[0]['code']}, \
time: {stock_data.iloc[0]['data_time']}, \
last price: {stock_data.iloc[0]['last_price']}, \
volume: {stock_data.iloc[0]['volume']}, \
turnover: {stock_data.iloc[0]['turnover']}"
            )

            # TODO Simulate work inside the invoked thread
            stock_code = stock_data.iloc[0]['code']

            time.sleep(0.1)

            # When the work is done:
            # - unsubscribe the stock code from Futu OpenD Gateway
            # - remove the consumer worker thread from the consumer_worker_threadpool
            #
            # NOTE 订阅之后至少1分钟才能取消订阅
            ret_unsub, err_message_unsub = self.quote_ctx.unsubscribe(stock_code, [SubType.QUOTE])

            if ret_unsub == RET_OK:
                del consumer_worker_threadpool[stock_code]
                #self.logger_consumer_thread.info("stock unsubscribe successfully!")
            else:
                self.logger_consumer_thread.error(f"stock unsubscribe failed! : {err_message_unsub}")
                # TODO if unsubscribe not successful, sleep for a while and try again
                # time.sleep(10)

            self.data_queue.task_done()

        self.logger_consumer_thread.info("Stopped.")

        # Stop the Log File Writer
        self.listener_consumer_thread.stop()


class StockQuoteHandler(StockQuoteHandlerBase):
    def on_recv_rsp(self, rsp_pb):
        ret_code, data = super(StockQuoteHandler,self).on_recv_rsp(rsp_pb)
        if ret_code != RET_OK:
            # print("[Futu - StockQuoteHandler] error, msg: %s" % data)
            return RET_ERROR, data
        
        # StockQuoteHandler 自己的处理逻辑
        stock_code = data.iloc[0]['code']

        '''
        print(f"[Futu - StockQuoteHandler] \
            code: {stock_code}, \
            time: {data.iloc[0]['data_time']}, \
            last price: {data.iloc[0]['last_price']}, \
            volume: {data.iloc[0]['volume']}, \
            turnover: {data.iloc[0]['turnover']}"
        )
        '''

        # Push stock code to the queue of Consumer Worker Thread 
        consumer_worker_threadpool[stock_code].insert_stock_data(data)

        return RET_OK, data


def producer(quote_ctx : OpenContextBase, stop_event: threading.Event):
    """Periodically query stock screener to get candidate stocks, and pushes the stock code to a thread-safe queue."""
    # Start the Log File Writer (for main thread)
    logger_producer_thread, listener_producer_thread = setup_queued_logger("app_producer.log")
    listener_producer_thread.start()

    logger_producer_thread.info("Started.")
    
    while not stop_event.is_set():
        # set filter criteria for stock screener
        filter_1 = SimpleFilter()
        filter_1.stock_field = StockField.MARKET_VAL
        filter_1.filter_min = 100000000000
        #filter_1.filter_max = 
        filter_1.is_no_filter = False
        # filter_1.sort = SortDir.ASCEND

        filter_2 = AccumulateFilter()
        filter_2.stock_field = StockField.CHANGE_RATE
        filter_2.filter_min = 3.0
        #filter_2.filter_max = 
        filter_2.is_no_filter = False
        # filter_2.sort = SortDir.ASCEND
        filter_2.days = 1 # TODO double check if "0" means "today"

        filter_3 = AccumulateFilter()
        filter_3.stock_field = StockField.TURNOVER
        filter_3.filter_min = 5000000000
        #filter_3.filter_max = 
        filter_3.is_no_filter = False
        # filter_3.sort = SortDir.ASCEND
        filter_3.days = 1 # TODO double check if "0" means "today"

        nBegin = 0
        last_page = False
        ret_list = list()

        while not last_page:
            nBegin += len(ret_list)
            ret, ls = quote_ctx.get_stock_filter(market=MARKET_TO_TRADE, filter_list=[filter_1, filter_2, filter_3], begin=nBegin)
            if ret == RET_OK:
                last_page, all_count, ret_list = ls
                
                logger_producer_thread.info(f"all count = {all_count}")
                
                for item in ret_list:
                    # item.stock_code  # 取股票代码
                    # item.stock_name  # 取股票名称
                    # item[filter_1]   # 取 filter_1 对应的变量值
                    # item[filter_2]   # 取 filter_2 对应的变量值
                    # item[filter_3]   # 获取 filter_3 的数值
                    logger_producer_thread.info(f"Stock Code: {item.stock_code}, Filter 1 Value: {item[filter_1]}, Filter 2 Value: {item[filter_2]}, Filter 3 Value: {item[filter_3]}")
                    
                    # Prepare the Consumer Worker Thread for that stock code
                    if item.stock_code not in consumer_worker_threadpool:
                        consumer_worker_threadpool[item.stock_code] = ConsumerWorkerThread(item.stock_code, quote_ctx, stop_event)
                        consumer_worker_threadpool[item.stock_code].start()

                    # Subscribe stock data
                    ret, data = quote_ctx.subscribe([item.stock_code], [SubType.QUOTE]) # 订阅实时报价类型，OpenD 开始持续收到服务器的推送

                    if ret == RET_OK:
                        logger_producer_thread.info(f"subscribe stock successful: {data}")
                    else:
                        logger_producer_thread.error(f"subscribe stock failed: {data}")
            else:
                logger_producer_thread.error(f"get stock screener failed: {ls}")
            
            time.sleep(STOCK_SCREENER_RUN_INTERVAL)

    logger_producer_thread.info("Stopped.")

    # Stop the Log File Writer
    listener_producer_thread.stop()


def main():
    # Start the Log File Writer (for main thread)
    logger_main_thread, listener_main_thread = setup_queued_logger("app_main.log")
    listener_main_thread.start()

    # get the number of CPUs present in the system, which is useful for determining how many threads to spawn
    logger_main_thread.info(f"Number of CPUs in the system: {os.cpu_count()}")

    # check if Python 3.13+ is installed and enabled free-threaded mode
    logger_main_thread.info(f"Python version: {sys.version}")
    
    # note：sys._is_gil_enabled() is the official API for checking if GIL is enabled
    if hasattr(sys, "_is_gil_enabled"):
        logger_main_thread.info(f"GIL is enabled: {sys._is_gil_enabled()}")
    else:
        logger_main_thread.warning("Unable to detect GIL status, please ensure you are using a Python 3.13+ free-threaded version")

    # Configure Futu OpenD Gateway details (assumes local OpenD gateway instance is running)
    quote_ctx = OpenQuoteContext(host=OPEND_HOST, port=OPEND_PORT)

    # set stock data handler
    handler = StockQuoteHandler()
    quote_ctx.set_handler(handler)  # 设置实时报价回调

    stop_event = threading.Event()

    # 1. Start the Producer thread 
    # (and it will spawn Consumer Worker threads as needed)
    producer_thread = threading.Thread(
        target=producer, args=(quote_ctx, stop_event), name="ProducerThread"
    )
    producer_thread.start()

    # 2. Let the system run for a bit
    run_duration = 10
    logger_main_thread.info(f"System running for {run_duration} seconds...")
    try:
        time.sleep(run_duration)
    except KeyboardInterrupt:
        logger_main_thread.info("Interrupted by user.")

    # 3. Graceful Shutdown Sequence
    logger_main_thread.info("Initiating shutdown...")
    stop_event.set()

    # Wait for Producer thread to exit
    producer_thread.join()

    # Wait for all consumer worker threads to finish processing their queues
    for consumer_worker_thread in consumer_worker_threadpool.values():
        if consumer_worker_thread is not None:
            consumer_worker_thread.join()

    logger_main_thread.info("All Producer thread and consumer worker threads are shut down successfully.")

    quote_ctx.close()   # 关闭当条连接，OpenD 会在1分钟后自动取消相应股票相应类型的订阅
    logger_main_thread.info("Connection to Futu OpenD Gateway closed.")

    # Stop the Log File Writer 
    listener_main_thread.stop()


if __name__ == "__main__":
    main()
