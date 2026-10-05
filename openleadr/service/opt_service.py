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

from . import service, handler, VTNService
from openleadr import utils
import logging
logger = logging.getLogger('openleadr')

# ╔══════════════════════════════════════════════════════════════════════════╗
# ║                                OPT SERVICE                               ║
# ╚══════════════════════════════════════════════════════════════════════════╝
# ┌──────────────────────────────────────────────────────────────────────────┐
# │ The VEN can inform the VTN of an opt-in / opt-out schedule or of a       │
# │ (customer) override of a specific event:                                 │
# │                                                                          │
# │ ┌────┐                                                            ┌────┐ │
# │ │VEN │                                                            │VTN │ │
# │ └─┬──┘                                                            └─┬──┘ │
# │   │────────────────────oadrCreateOpt(optID, optType)──────────────▶│    │
# │   │                                                                 │    │
# │   │◀ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─oadrCreatedOpt(optID) ─ ─ ─ ─ ─ ─ ─ ─ ─ ─│    │
# │   │                                                                 │    │
# │   │─────────────────────────oadrCancelOpt(optID)───────────────────▶│    │
# │   │                                                                 │    │
# │   │◀ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─oadrCanceledOpt(optID)─ ─ ─ ─ ─ ─ ─ ─ ─ ─│    │
# │   │                                                                 │    │
# └──────────────────────────────────────────────────────────────────────────┘


@service('EiOpt')
class OptService(VTNService):

    def __init__(self, vtn_id):
        super().__init__(vtn_id)
        self.opts = {}   # ven_id -> list of opt payloads that are currently active

    @handler('oadrCreateOpt')
    async def create_opt(self, payload):
        """
        The VEN informs us of an opt schedule or event override.
        Calls the (optional) on_create_opt handler and acknowledges with an oadrCreatedOpt.
        """
        ven_id = payload.get('ven_id')
        self.opts.setdefault(ven_id, [])
        utils.pop_by(self.opts[ven_id], 'opt_id', payload.get('opt_id'))
        self.opts[ven_id].append(payload)
        await utils.await_if_required(self.on_create_opt(payload))
        return 'oadrCreatedOpt', {'opt_id': payload.get('opt_id')}

    def on_create_opt(self, payload):
        """
        Placeholder for the on_create_opt handler. The payload contains (at least)
        ven_id, opt_id, opt_type, opt_reason, created_date_time and, if the opt refers
        to a specific event, event_id and modification_number.
        """
        logger.info(f"VEN {payload.get('ven_id')} sent an opt {payload.get('opt_type')} "
                    f"({payload.get('opt_reason')}) with opt_id {payload.get('opt_id')}. "
                    "Register an 'on_create_opt' handler to process this.")
        return None

    @handler('oadrCancelOpt')
    async def cancel_opt(self, payload):
        """
        The VEN cancels a previously sent opt schedule.
        """
        ven_id = payload.get('ven_id')
        if ven_id in self.opts:
            utils.pop_by(self.opts[ven_id], 'opt_id', payload.get('opt_id'))
        await utils.await_if_required(self.on_cancel_opt(payload))
        return 'oadrCanceledOpt', {'opt_id': payload.get('opt_id')}

    def on_cancel_opt(self, payload):
        """
        Placeholder for the on_cancel_opt handler. The payload contains ven_id and opt_id.
        """
        logger.info(f"VEN {payload.get('ven_id')} cancelled opt {payload.get('opt_id')}. "
                    "Register an 'on_cancel_opt' handler to process this.")
        return None
