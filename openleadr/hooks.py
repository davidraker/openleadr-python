# SPDX-License-Identifier: Apache-2.0

# Copyright 2020 Contributors to OpenLEADR

# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#     http://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

import asyncio
import logging
logger = logging.getLogger('openleadr')

# Hook points that are called by the VTN services. The 'message_received',
# 'message_sent' and 'schema_violation' hooks are awaited in order (see call_async),
# so that e.g. database writes complete before the response is sent.
#
# message_received(message_type, ven_id, raw, payload, remote, schema_error)
# message_sent(message_type, ven_id, raw, payload, in_reply_to, http_status)
# schema_violation(raw, error, remote)
HOOKS = {'before_parse': [],
         'before_handle': [],
         'after_handle': [],
         'before_respond': [],
         'message_received': [],
         'message_sent': [],
         'schema_violation': []}


def register(hook_point, callback):
    """
    Register a callback (function or coroutine function) for a hook point.
    """
    if hook_point not in HOOKS:
        raise ValueError(f"""The hook_point must be one of '{', '.join(HOOKS.keys())}', """
                         f"""you provided '{hook_point}'""")
    HOOKS[hook_point].append(callback)


def unregister(hook_point, callback):
    """
    Remove a previously registered callback from a hook point.
    """
    if callback in HOOKS.get(hook_point, []):
        HOOKS[hook_point].remove(callback)


def clear(hook_point=None):
    """
    Remove all callbacks from one (or all) hook points.
    """
    for point in ([hook_point] if hook_point else list(HOOKS)):
        HOOKS[point] = []


def call(hook_point, *args, **kwargs):
    """
    Fire-and-forget invocation of the hooks for a hook point.
    """
    loop = asyncio.get_event_loop()
    for hook in HOOKS.get(hook_point, []):
        result = hook(*args, **kwargs)
        if asyncio.iscoroutine(result):
            loop.create_task(result)


async def call_async(hook_point, *args, **kwargs):
    """
    Invoke the hooks for a hook point and await any coroutines, in registration order.
    Exceptions in hooks are logged and do not interrupt message processing.
    """
    for hook in HOOKS.get(hook_point, []):
        try:
            result = hook(*args, **kwargs)
            if asyncio.iscoroutine(result):
                await result
        except Exception as err:
            logger.error(f"Hook {hook} for '{hook_point}' raised {err.__class__.__name__}: {err}")
