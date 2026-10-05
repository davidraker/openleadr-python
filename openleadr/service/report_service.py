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
from asyncio import iscoroutine
from openleadr import objects, utils
import logging
import inspect
logger = logging.getLogger('openleadr')

# ╔══════════════════════════════════════════════════════════════════════════╗
# ║                              REPORT SERVICE                              ║
# ╚══════════════════════════════════════════════════════════════════════════╝
# ┌──────────────────────────────────────────────────────────────────────────┐
# │ The VEN can register its reporting capabilities.                         │
# │                                                                          │
# │ ┌────┐                                                            ┌────┐ │
# │ │VEN │                                                            │VTN │ │
# │ └─┬──┘                                                            └─┬──┘ │
# │   │───────────────oadrRegisterReport(METADATA Report)──────────────▶│    │
# │   │                                                                 │    │
# │   │◀ ─ ─ ─ ─oadrRegisteredReport(optional oadrReportRequest) ─ ─ ─ ─│    │
# │   │                                                                 │    │
# │   │                                                                 │    │
# │   │─────────────oadrCreatedReport(if report requested)─────────────▶│    │
# │   │                                                                 │    │
# │   │◀ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ oadrResponse()─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─│    │
# │   │                                                                 │    │
# │                                                                          │
# └──────────────────────────────────────────────────────────────────────────┘
# ┌──────────────────────────────────────────────────────────────────────────┐
# │ A report can also be canceled                                            │
# │                                                                          │
# │ ┌────┐                                                            ┌────┐ │
# │ │VEN │                                                            │VTN │ │
# │ └─┬──┘                                                            └─┬──┘ │
# │   │───────────────oadrRegisterReport(METADATA Report)──────────────▶│    │
# │   │                                                                 │    │
# │   │◀ ─ ─ ─ ─oadrRegisteredReport(optional oadrReportRequest) ─ ─ ─ ─│    │
# │   │                                                                 │    │
# │   │                                                                 │    │
# │   │─────────────oadrCreatedReport(if report requested)─────────────▶│    │
# │   │                                                                 │    │
# │   │◀ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ oadrResponse()─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─│    │
# │   │                                                                 │    │
# │                                                                          │
# └──────────────────────────────────────────────────────────────────────────┘


@service('EiReport')
class ReportService(VTNService):

    def __init__(self, vtn_id):
        super().__init__(vtn_id)
        self.report_callbacks = {}      # (report_request_id, r_id) -> callback
        self.registered_reports = {}    # ven_id -> list of METADATA reports (with the base report_name)
        self.requested_reports = {}     # ven_id -> list of objects.ReportRequest that we requested
        self.created_reports = {}       # ven_id -> list of report_request_ids the VEN confirmed
        self.canceled_reports = {}      # ven_id -> list of report_request_ids the VEN confirmed cancelled

    @handler('oadrRegisterReport')
    async def register_report(self, payload):
        """
        Handle the VENs reporting capabilities.
        """
        report_requests = []
        args = inspect.signature(self.on_register_report).parameters
        if all(['ven_id' in args, 'resource_id' in args, 'measurement' in args,
                'min_sampling_interval' in args, 'max_sampling_interval' in args,
                'unit' in args, 'scale' in args]):
            mode = 'compact'
        else:
            mode = 'full'

        if payload.get('reports') is None:
            # If the client does not send any reports, reply with an empty oadrRegisteredReport message.
            return 'oadrRegisteredReport', {'report_requests': []}

        ven_id = payload.get('ven_id')
        if ven_id not in self.registered_reports:
            self.registered_reports[ven_id] = []

        for report in payload['reports']:
            # Store the registered (METADATA) report under its base report name. Any previous
            # registration of the same report_specifier_id is replaced.
            base_name = utils.strip_metadata_prefix(report['report_name'])
            report_copy = report.copy()
            report_copy['report_name'] = base_name
            report_copy['ven_id'] = ven_id
            utils.pop_by(self.registered_reports[ven_id],
                         'report_specifier_id', report.get('report_specifier_id'))
            self.registered_reports[ven_id].append(report_copy)

            if base_name in ('HISTORY_USAGE', 'HISTORY_GREENBUTTON'):
                # History reports are requested on demand (see OpenADRServer.request_report)
                report_requests.append(None)
                continue

            # Make the ven_id available to full-mode handlers
            report = dict(report)
            report['ven_id'] = ven_id

            if mode == 'compact':
                results = []
                for rd in report.get('report_descriptions', []):
                    measurement = rd.get('measurement') or {}
                    if base_name == 'TELEMETRY_STATUS' and not measurement:
                        measurement_name, unit, scale = 'Status', None, None
                    else:
                        measurement_name = measurement.get('description') or measurement.get('name')
                        unit = measurement.get('unit')
                        scale = measurement.get('scale')
                    sampling_rate = rd.get('sampling_rate') or {}
                    results.append(self.on_register_report(ven_id=ven_id,
                                                           resource_id=(rd.get('report_data_source') or {}).get('resource_id'),
                                                           measurement=measurement_name,
                                                           unit=unit,
                                                           scale=scale,
                                                           min_sampling_interval=sampling_rate.get('min_period'),
                                                           max_sampling_interval=sampling_rate.get('max_period')))
                results = await utils.gather_if_required(results)
            else:
                results = await utils.await_if_required(self.on_register_report(report))

            # Perform some rudimentary checks on the returned type
            if results is not None:
                if not isinstance(results, list):
                    logger.error("Your on_register_report handler must return a list of tuples or None; "
                                 f"it returned '{results}' ({results.__class__.__name__}).")
                    results = None
                else:
                    for i, r in enumerate(results):
                        if r is None:
                            continue
                        if not isinstance(r, tuple):
                            if mode == 'compact':
                                logger.error("Your on_register_report handler must return a tuple or None; "
                                             f"it returned '{r}' ({r.__class__.__name__}).")
                            elif mode == 'full':
                                logger.error("Your on_register_report handler must return a list of tuples or None; "
                                             f"The first item from the list was '{r}' ({r.__class__.__name__}).")
                            results[i] = None
                    # If we used compact mode, prepend the r_id to each result
                    # (this is already there when using the full mode)
                    if mode == 'compact':
                        results = [(report['report_descriptions'][i]['r_id'], *results[i])
                                   for i in range(len(report['report_descriptions'])) if isinstance(results[i], tuple)]
            report_requests.append(results)
        utils.validate_report_request_tuples(report_requests, mode=mode)

        for i, report_request in enumerate(report_requests):
            if report_request is None or len(report_request) == 0 or all(rrq is None for rrq in report_request):
                continue
            # Check if all sampling rates per report_request are the same
            sampling_interval = min(rrq[2] for rrq in report_request if isinstance(rrq, tuple))
            if not all(rrq is not None and report_request[0][2] == sampling_interval for rrq in report_request):
                logger.error("OpenADR does not support multiple different sampling rates per "
                             "report. OpenLEADR will set all sampling rates to "
                             f"{sampling_interval}")

        # Form the report request
        oadr_report_requests = []
        for i, report_request in enumerate(report_requests):
            if report_request is None or len(report_request) == 0 or all(rrq is None for rrq in report_request):
                continue

            orig_report = payload['reports'][i]
            report_specifier_id = orig_report['report_specifier_id']
            report_request_id = utils.generate_id()
            specifier_payloads = []
            for rrq in report_request:
                if rrq is None:
                    continue
                if len(rrq) == 3:
                    r_id, callback, sampling_interval = rrq
                    report_interval = sampling_interval
                elif len(rrq) == 4:
                    r_id, callback, sampling_interval, report_interval = rrq

                report_description = utils.find_by(orig_report['report_descriptions'], 'r_id', r_id) or {}
                reading_type = report_description.get('reading_type', 'Direct Read')
                specifier_payloads.append(objects.SpecifierPayload(r_id=r_id,
                                                                   reading_type=reading_type))
                # Append the callback to our list of known callbacks
                self.report_callbacks[(report_request_id, r_id)] = callback

            # Add the ReportSpecifier to the ReportRequest
            report_specifier = objects.ReportSpecifier(report_specifier_id=report_specifier_id,
                                                       granularity=sampling_interval,
                                                       report_back_duration=report_interval,
                                                       specifier_payloads=specifier_payloads)

            # Add the ReportRequest to our outgoing message
            oadr_report_requests.append(objects.ReportRequest(report_request_id=report_request_id,
                                                              report_specifier=report_specifier))

        # Put the report requests back together
        response_type = 'oadrRegisteredReport'
        response_payload = {'report_requests': oadr_report_requests}

        # Store the requested reports
        self.requested_reports.setdefault(ven_id, []).extend(oadr_report_requests)
        return response_type, response_payload

    async def on_register_report(self, payload):
        """
        Pre-handler for a oadrOnRegisterReport message. This will call your own handler (if defined)
        to allow for requesting the offered reports.
        """
        logger.warning("You should implement and register your own on_register_report handler "
                       "if you want to receive reports from a VEN. This handler will receive the "
                       "following arguments: ven_id, resource_id, measurement, unit, scale, "
                       "min_sampling_interval, max_sampling_interval and should return either "
                       "None or (callback, sampling_interval) or "
                       "(callback, sampling_interval, reporting_interval).")
        return None

    def add_report_request(self, ven_id, report_request, callback=None):
        """
        Register a VTN-initiated report request so that incoming oadrUpdateReports can be
        matched to it. Used by OpenADRServer.request_report.
        """
        self.requested_reports.setdefault(ven_id, []).append(report_request)
        if callback is not None:
            for specifier_payload in report_request.report_specifier.specifier_payloads:
                r_id = utils.getmember(specifier_payload, 'r_id')
                self.report_callbacks[(report_request.report_request_id, r_id)] = callback

    def remove_report_request(self, ven_id, report_request_id):
        """
        Forget a report request (and its callbacks), e.g. after it was cancelled.
        """
        if ven_id in self.requested_reports:
            utils.pop_by(self.requested_reports[ven_id], 'report_request_id', report_request_id)
        for key in [key for key in self.report_callbacks if key[0] == report_request_id]:
            self.report_callbacks.pop(key)

    @handler('oadrUpdateReport')
    async def update_report(self, payload):
        """
        Handle a report that we received from the VEN.

        If an 'on_update_report' handler was registered, it receives every complete report
        (including the ven_id, report_request_id, report_specifier_id, report_name and the
        intervals). Additionally, callbacks that were registered per (report_request_id, r_id)
        receive a list of (datetime, value) tuples.
        """
        ven_id = payload.get('ven_id')
        for report in payload.get('reports') or []:
            report['ven_id'] = ven_id
            report_request_id = report.get('report_request_id')
            if 'on_update_report' in self.__dict__ or not self.report_callbacks:
                await utils.await_if_required(self.on_update_report(report))

            # Intervals with several payloads are expanded so each payload is delivered separately
            flat_intervals = []
            for ri in report.get('intervals') or []:
                payloads = ri.get('report_payload') if isinstance(ri, dict) else None
                if isinstance(payloads, dict):
                    flat_intervals.append(ri)
                elif isinstance(payloads, list):
                    flat_intervals.extend({**ri, 'report_payload': p} for p in payloads if isinstance(p, dict))
            intervals = flat_intervals
            for r_id, values in utils.group_by(intervals, 'report_payload.r_id').items():
                # Find the callback that was registered.
                if (report_request_id, r_id) in self.report_callbacks:
                    # Collect the values
                    values = [(ri.get('dtstart'), ri['report_payload'].get('value')) for ri in values]
                    # Call the callback function to deliver the values
                    await utils.await_if_required(self.report_callbacks[(report_request_id, r_id)](values))

        response_type = 'oadrUpdatedReport'
        response_payload = {}
        return response_type, response_payload

    async def on_update_report(self, payload):
        """
        Placeholder for the on_update_report handler.
        """
        logger.warning("You should implement and register your own on_update_report handler "
                       "to deal with reports that your receive from the VEN. This handler will "
                       "receive either a complete oadrReport dict, or a list of (datetime, value) "
                       "tuples that you can then process how you see fit. You don't "
                       "need to return anything from that handler.")
        return None

    @handler('oadrCreatedReport')
    async def created_report(self, payload):
        """
        Handle the confirmation that a report was created.
        """
        ven_id = payload.get('ven_id')
        if ven_id not in self.created_reports:
            self.created_reports[ven_id] = []

        for pending_report in payload.get('pending_reports') or []:
            report_request_id = pending_report.get('report_request_id')
            if report_request_id is not None and report_request_id not in self.created_reports[ven_id]:
                self.created_reports[ven_id].append(report_request_id)

        # Check if all requested reports were created
        for requested_report in self.requested_reports.get(ven_id, []):
            if requested_report.report_request_id not in self.created_reports[ven_id]:
                logger.warning(f"The requested report with id {requested_report.report_request_id} "
                               "was not created by the VEN. You may want to contact the VEN to "
                               "determine the problem. The requested reports was: \n"
                               f"{requested_report}")
        await utils.await_if_required(self.on_created_report(payload))

    async def on_created_report(self, payload):
        """
        Placeholder for the on_created_report handler, may be overwritten by the user.
        """
        logger.info(f"""VEN {payload.get('ven_id')} created reports with reportRequestIDs """
                    f"""'{"', '".join([str(r.get('report_request_id')) for r in payload.get('pending_reports') or []])}'.""")

    @handler('oadrCanceledReport')
    async def canceled_report(self, payload):
        """
        Handle the confirmation that a report was cancelled (in response to our oadrCancelReport).
        The payload contains the list of reports that are still pending at the VEN.
        """
        ven_id = payload.get('ven_id')
        still_pending = [p.get('report_request_id') for p in payload.get('pending_reports') or []]
        for requested_report in list(self.requested_reports.get(ven_id, [])):
            if requested_report.report_request_id not in still_pending:
                self.canceled_reports.setdefault(ven_id, []).append(requested_report.report_request_id)
                self.remove_report_request(ven_id, requested_report.report_request_id)
        await utils.await_if_required(self.on_canceled_report(payload))

    async def on_canceled_report(self, payload):
        """
        Placeholder for the on_canceled_report handler, may be overwritten by the user.
        """
        logger.info(f"VEN {payload.get('ven_id')} confirmed the report cancellation; still pending: "
                    f"{[p.get('report_request_id') for p in payload.get('pending_reports') or []]}")

    @handler('oadrRegisteredReport')
    async def registered_report(self, payload):
        if 'on_registered_report' not in self.__dict__:
            logger.info(f"VEN {payload.get('ven_id')} indicated that it has registered "
                        "your VTN-provided reports, but you are not handling that yet.")
        else:
            await utils.await_if_required(self.on_registered_report(payload))
