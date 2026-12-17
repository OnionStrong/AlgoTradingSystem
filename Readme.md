Algo Trading System - for experimenting trading ideas.

- StockScreener:
    - Program logic:
        - define stock screening criteria
        - run stock screening periodically to find candidate stocks
        - for each of candidate stocks:
            - request to get streaming stock data
            - on each piece of streaming stock data, monitor if the stock neets another set of criteria
            - if criteria is met, place order
    - Technical considerations:
        - Use the following techniques for quick trading idea prototyping:
            - choose Python (rather than C++)
            - use AI coding assistants to generate and troubleshoot code
        - explore if Python 3.14+ (with true multithreading (no-GIL)) can satisfy millisecond-level processing speed
            - if not satisfy, use AI coding assistants again to optimize
                - convert to another program language
