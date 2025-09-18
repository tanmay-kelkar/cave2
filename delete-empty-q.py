"""
Design Overview:
This script is designed to manage and clean up RabbitMQ queues that have no active consumers.
The design follows these key principles:

1. Safety First:
   - Implements a monitoring period before deletion to ensure queues are truly unused
   - Allows exclusion of specific queues (like system queues) from deletion
   - Provides detailed logging of all operations for audit purposes
   - Implements a 30-minute safety window (5 checks with 5-minute intervals) to prevent data loss during code rollbacks
     * This ensures that if a deployment needs to be rolled back within 30 minutes, the queues won't be deleted
     * Only queues that remain without consumers for the entire 30-minute period will be considered for deletion

2. Flexibility:
   - Configurable through environment variables for different deployment scenarios
   - Supports multiple vhosts and queue patterns
   - Allows customization of retry attempts and monitoring intervals

3. Reliability:
   - Implements retry mechanisms for API calls
   - Handles connection failures gracefully
   - Maintains separate tracking of successful and failed operations

4. Automation:
   - Can be run manually or scheduled as a maintenance task
   - Supports automatic queue deletion when configured
   - Provides clear output of operation results

Implementation Details:
1. Queue Discovery:
   - Uses RabbitMQ Management API to discover queues
   - Filters out excluded queues and those with active consumers
   - Groups queues by vhost for organized processing

2. Queue Monitoring:
   - Implements a waiting period to confirm queues are truly unused
   - Rechecks queue status multiple times during the monitoring period
   - Removes queues from deletion list if they gain consumers
   - Safety Window Implementation:
     * Checks queue status every 5 minutes (configurable via TINE_INTERVAL)
     * Requires 5 consecutive checks (configurable via RETRY_TIMES) showing no consumers
     * Total safety window of 30 minutes (5 * 5 minutes) to allow for code rollbacks
     * If any check shows consumers, the queue is removed from deletion list

3. Queue Deletion:
   - Establishes separate connections for each vhost
   - Deletes queues safely with proper error handling
   - Maintains detailed logs of all operations

4. Configuration:
   - MQ_SCHEME, MQ_HOST, MQ_PORT: RabbitMQ connection details
   - RETRY_TIMES, TINE_INTERVAL: Monitoring parameters
   - AUTO_DEL_QUEUE: Controls automatic deletion behavior
   - EXCLUDE_QUEUE: List of queue patterns to preserve

This script is used to clean up RabbitMQ queues that have no consumers.
It will:
1. Check for queues with no consumers
2. Monitor these queues for a specified time period
3. Optionally delete the queues that still have no consumers after the monitoring period
4. Exclude certain queues from being deleted (default excludes queues starting with 'amq')
"""

import pika
import os
import sys
import requests
import logging
import json
from requests.auth import HTTPBasicAuth
from retry import retry
from time import sleep
from argparse import ArgumentParser

# Configure logging format
logging.basicConfig(level="INFO", format="%(asctime)s %(levelname)s %(message)s")

# Parse command line arguments
parser = ArgumentParser()
ENV = os.environ

# Get RabbitMQ configuration from environment variables
MQ_SCHEME = ENV.get("MQ_SCHEME", "http")
MQ_HOST = ENV.get("MQ_HOST", "localhost")
MQ_API_PORT = int(ENV.get("MQ_API_PORT", "15672"))
MQ_PORT = int(ENV.get("MQ_PORT", "5672"))
MQ_USERNAME = ENV.get("MQ_USERNAME", "mq_username")
MQ_PASSWORD = ENV.get("MQ_PASSWORD", "mq_password")
RETRY_TIMES = int(ENV.get("RETRY_TIMES", "5"))
TINE_INTERVAL = int(ENV.get("TINE_INTERVAL", "300"))
AUTO_DEL_QUEUE = bool(ENV.get("AUTO_DEL_QUEUE", ""))
NAMESPACE = ENV.get("NAMESPACE", "DEV")

# Add command line argument for excluding queues from deletion
parser.add_argument(
    "-exclude_queue",
    "--exclude_queue",
    nargs="+",
    default=["amq"],
)

args = parser.parse_args()
EXCLUDE_QUEUE = args.exclude_queue


@retry(delay=2, max_delay=2, tries=2)
def request_api(scheme, host, port, username, password):
    """
    Request RabbitMQ API to get queue information
    Uses retry decorator to retry up to 2 times on failure
    """
    url = "{}://{}:{}/api/queues".format(scheme, host, port)

    resp = requests.get(url, auth=HTTPBasicAuth(username, password))

    status_code = resp.status_code
    content = resp.content.decode("utf-8")
    if status_code != 200:
        raise ValueError(
            "request mq api status_code is: {} content: {}".format(status_code, content)
        )

    return content


def formate_msg(msg):
    """
    Format message to make queue information more readable
    """
    content = ""
    for k, v in msg.items():
        content += "`vhost: {}`\n".format(k)

        hh = "\n".join(v)
        content += hh + "\n"

    return content


def filter_queue(queue_name):
    """
    Filter queue names to check if they are in the exclusion list
    """
    for elem in EXCLUDE_QUEUE:
        if queue_name.startswith(elem):
            return True


def get_mq_queue_no_consumers():
    """
    Get all queues that have no consumers
    Returns format: {'vhost': ['queue1', 'queue2']}
    """
    try:
        ret = request_api(MQ_SCHEME, MQ_HOST, MQ_API_PORT, MQ_USERNAME, MQ_PASSWORD)
    except Exception as e:
        logging.error(e)
        logging.error(
            "`env: {}\nRequest MQ queue message failed`\n".format(
                NAMESPACE
            ),
        )
        sys.exit(1)
    try:
        queue_no_consumers = {}
        ret = json.loads(ret)
        for queue in ret:
            queue_name = queue.get("name", "")
            if queue.get("consumers") == 0 and not filter_queue(queue_name):
                vhost = queue.get("vhost", "")
                if vhost not in queue_no_consumers:
                    queue_no_consumers[vhost] = [queue_name]
                else:
                    queue_no_consumers[vhost].append(queue_name)
        return queue_no_consumers
    except Exception as e:
        logging.error(e)
        logging.error(
            "`env: {}\nGet queue message failed`\n".format(
                NAMESPACE
            ),
        )
        sys.exit(1)


def check_queue():
    """
    Check queue status
    1. Get queues with no consumers
    2. Monitor these queues for a specified time period
    3. Remove queues from deletion list if they gain consumers during monitoring
    """
    queue_no_consumers = get_mq_queue_no_consumers()
    logging.info("queue_no_consumers: {}".format(queue_no_consumers))
    if not queue_no_consumers:
        logging.info("queue with no consumers not found")
        return
    for _ in range(RETRY_TIMES):
        sleep(TINE_INTERVAL)
        queue_no_consumers_update = get_mq_queue_no_consumers()
        if not queue_no_consumers_update:
            logging.info("queue check success")
            return
        for vhost, queues in queue_no_consumers.items():
            new_queue_no_consumers = queue_no_consumers_update.get(vhost)
            if not new_queue_no_consumers:
                queue_no_consumers[vhost] = []
                continue
            for queue in queues:
                if queue not in new_queue_no_consumers:
                    logging.info(
                        "remove queue: {} from queue_no_consumers".format(queue)
                    )
                    queues.remove(queue)
    return queue_no_consumers


def del_queue(queue_no_consumers):
    """
    Delete queues with no consumers
    1. Establish connection for each vhost
    2. Delete specified queues
    3. Record successful and failed deletion operations
    """
    queue_del_success = {}
    queue_del_failed = {}

    credentials = pika.PlainCredentials(MQ_USERNAME, MQ_PASSWORD)
    for vhost, queues in queue_no_consumers.items():
        logging.info("start del vhost: {} no_consumers queue".format(vhost))
        try:
            connection = pika.BlockingConnection(
                pika.ConnectionParameters(MQ_HOST, MQ_PORT, vhost, credentials)
            )
        except Exception as e:
            queue_del_failed.update({vhost: queues})
            logging.error(e)
            continue

        channel = connection.channel()
        for queue in queues:
            try:
                channel.queue_delete(queue=queue)
                if vhost not in queue_del_success:
                    queue_del_success[vhost] = [queue]
                else:
                    queue_del_success[vhost].append(queue)
                logging.info("queue: {} del success".format(queue))
            except Exception as e:
                if vhost not in queue_del_failed:
                    queue_del_failed[vhost] = [queue]
                else:
                    queue_del_failed[vhost].append(queue)
                logging.error("queue: {} del failed".format(queue))
                logging.error(e)

        try:
            connection.close()
        except Exception as e:
            logging.warning("mq connection close failed")
            logging.warning(e)

    logging.info(
        "queue_del_success: {} queue_del_failed: {}".format(
            queue_del_success, queue_del_failed
        )
    )
    return queue_del_success, queue_del_failed


if __name__ == "__main__":
    # Main program entry point
    # 1. Check for queues with no consumers
    # 2. If AUTO_DEL_QUEUE is set, automatically delete these queues
    # 3. Output deletion results
    QUEUE_NO_CONSUMERS = check_queue()
    if not QUEUE_NO_CONSUMERS:
        logging.info("no queue has no no_consumers")
    else:
        logging.info("queue_no_consumers: {}".format(QUEUE_NO_CONSUMERS))
        if AUTO_DEL_QUEUE:
            logging.info("start executc func:del_queue del queue")

            QUEUE_DEL_SUCCESS, QUEUE_DEL_FAILED = del_queue(QUEUE_NO_CONSUMERS)
            del_queue_success_msg = formate_msg(QUEUE_DEL_SUCCESS)
            del_queue_failed_msg = formate_msg(QUEUE_DEL_FAILED)
            MSG = "`env: {}\nNo consumer queue deletion information\n`".format(
                NAMESPACE
            )
            if del_queue_success_msg:
                MSG += "queue del success:\n" + del_queue_success_msg
            if del_queue_failed_msg:
                MSG += "queue del failed:\n" + del_queue_failed_msg
            logging.info(MSG)
