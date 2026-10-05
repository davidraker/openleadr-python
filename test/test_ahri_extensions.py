# SPDX-License-Identifier: Apache-2.0
"""
Tests for the extensions that were added to support extension (x-) reports, VTN-initiated
report requests, the opt service, richer event responses, lenient schema validation and
message hooks (used by the AHRI 1380 VTN test tool).
"""
import asyncio
import socket
from datetime import datetime, timedelta, timezone
from functools import partial

import pytest

from openleadr import OpenADRClient, OpenADRServer, enums, hooks, objects, utils
from openleadr.messaging import create_message, parse_message, validate_xml_schema


def free_port():
    with socket.socket() as s:
        s.bind(('127.0.0.1', 0))
        return s.getsockname()[1]


async def on_create_party_registration(registration_info, counter=None):
    if counter is not None:
        counter.append(registration_info['ven_name'])
    return 'ven123', 'reg123'


def make_server(**kwargs):
    port = free_port()
    server = OpenADRServer(vtn_id='testvtn', http_port=port, requested_poll_freq=timedelta(seconds=1), **kwargs)
    return server, f'http://localhost:{port}/OpenADR2/Simple/2.0b'


def add_ahri_status_report(client, sampling=timedelta(seconds=2)):
    async def inst_power():
        return 4200.0

    async def op_state():
        return 1

    client.add_report(callback=inst_power, resource_id='hvac1', report_specifier_id='x-AHRI_STATUS',
                      report_name='x-AHRI_STATUS', r_id='Inst Power', measurement='x-ahri_power',
                      unit='W', sampling_rate=sampling, report_duration=timedelta(hours=1))
    client.add_report(callback=op_state, resource_id='hvac1', report_specifier_id='x-AHRI_STATUS',
                      report_name='x-AHRI_STATUS', r_id='Operational State', measurement=None,
                      sampling_rate=sampling, report_duration=timedelta(hours=1))


# ---------------------------------------------------------------------------------------------
# Pure helpers
# ---------------------------------------------------------------------------------------------

def test_strip_metadata_prefix():
    assert utils.strip_metadata_prefix('METADATA_TELEMETRY_STATUS') == 'TELEMETRY_STATUS'
    assert utils.strip_metadata_prefix('x-METADATA_x-AHRI_STATUS') == 'x-AHRI_STATUS'
    assert utils.strip_metadata_prefix('x-AHRI_STATUS') == 'x-AHRI_STATUS'
    assert utils.strip_metadata_prefix('TELEMETRY_USAGE') == 'TELEMETRY_USAGE'
    assert utils.metadata_report_name('TELEMETRY_STATUS') == 'METADATA_TELEMETRY_STATUS'
    assert utils.metadata_report_name('x-AHRI_STATIC') == 'x-METADATA_x-AHRI_STATIC'
    assert utils.metadata_report_name('x-METADATA_x-AHRI_STATIC') == 'x-METADATA_x-AHRI_STATIC'
    assert utils.is_metadata_report_name('x-METADATA_x-AHRI_STATIC')
    assert not utils.is_metadata_report_name('x-AHRI_STATIC')


def _update_report_message(value_xml):
    report = objects.Report(report_specifier_id='x-AHRI_STATUS', report_name='x-AHRI_STATUS',
                            report_request_id='rr1', dtstart=datetime.now(timezone.utc),
                            intervals=[objects.ReportInterval(dtstart=datetime.now(timezone.utc),
                                                              report_payload=objects.ReportPayload(r_id='Inst Power',
                                                                                                   value=1.0))])
    msg = create_message('oadrUpdateReport', ven_id='ven123', request_id='req1', reports=[report])
    assert msg.count('<ei:payloadFloat><ei:value>1.0</ei:value></ei:payloadFloat>') == 1
    return msg.replace('<ei:payloadFloat><ei:value>1.0</ei:value></ei:payloadFloat>', value_xml)


def test_normalize_report_payload_variants():
    # Regular float payload
    _, payload = parse_message(_update_report_message('<ei:payloadFloat><ei:value>4200.5</ei:value></ei:payloadFloat>'))
    rp = payload['reports'][0]['intervals'][0]['report_payload']
    assert rp['value'] == 4200.5 and isinstance(rp['value'], float)

    # Resource status payload
    status_xml = ('<oadr:oadrPayloadResourceStatus><oadr:oadrOnline>true</oadr:oadrOnline>'
                  '<oadr:oadrManualOverride>false</oadr:oadrManualOverride></oadr:oadrPayloadResourceStatus>')
    msg = _update_report_message(status_xml)
    validate_xml_schema(msg)
    _, payload = parse_message(msg)
    rp = payload['reports'][0]['intervals'][0]['report_payload']
    assert rp['value'] is None
    assert rp['resource_status'] == {'online': True, 'manual_override': False}

    # Text in a float payload (schema-invalid, but tolerated by the parser)
    _, payload = parse_message(_update_report_message('<ei:payloadFloat><ei:value>Acme HVAC</ei:value></ei:payloadFloat>'))
    rp = payload['reports'][0]['intervals'][0]['report_payload']
    assert rp['value'] == 'Acme HVAC'


def test_created_opt_template_is_schema_valid():
    msg = create_message('oadrCreatedOpt', response={'response_code': 200,
                                                     'response_description': 'OK',
                                                     'request_id': 'req1'},
                         opt_id='opt123')
    validate_xml_schema(msg)
    message_type, payload = parse_message(msg)
    assert message_type == 'oadrCreatedOpt'
    assert payload['opt_id'] == 'opt123'


# ---------------------------------------------------------------------------------------------
# End-to-end: extension report registration and delivery
# ---------------------------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_x_report_registration_and_update():
    loop = asyncio.get_running_loop()
    register_future = loop.create_future()
    update_future = loop.create_future()
    callback_future = loop.create_future()

    async def on_register_report(report):
        if not register_future.done():
            register_future.set_result(report)
        return [(rd['r_id'], receive_values, timedelta(seconds=2)) for rd in report['report_descriptions']]

    async def receive_values(values):
        if not callback_future.done():
            callback_future.set_result(values)

    async def on_update_report(report):
        if not update_future.done():
            update_future.set_result(report)

    server, url = make_server()
    server.add_handler('on_create_party_registration', on_create_party_registration)
    server.add_handler('on_register_report', on_register_report)
    server.add_handler('on_update_report', on_update_report)
    await server.run_async()

    client = OpenADRClient(ven_name='myven', vtn_url=url)
    add_ahri_status_report(client)
    await client.run()
    try:
        report = await asyncio.wait_for(register_future, 5)
        assert report['report_name'] == 'x-METADATA_x-AHRI_STATUS'
        assert report['ven_id'] == 'ven123'
        assert report['report_specifier_id'] == 'x-AHRI_STATUS'
        r_ids = {rd['r_id'] for rd in report['report_descriptions']}
        assert r_ids == {'Inst Power', 'Operational State'}
        power = utils.find_by(report['report_descriptions'], 'r_id', 'Inst Power')
        assert power['measurement']['name'] == 'customUnit'
        assert power['measurement']['description'] == 'x-ahri_power'
        assert power['measurement']['unit'] == 'W'

        stored = server.registered_reports['ven123'][0]
        assert stored['report_name'] == 'x-AHRI_STATUS'
        assert stored['ven_id'] == 'ven123'

        update = await asyncio.wait_for(update_future, 10)
        assert update['ven_id'] == 'ven123'
        assert update['report_specifier_id'] == 'x-AHRI_STATUS'
        assert update['report_name'] == 'x-AHRI_STATUS'
        values = {ri['report_payload']['r_id']: ri['report_payload']['value'] for ri in update['intervals']}
        assert values['Inst Power'] == 4200.0
        assert values['Operational State'] == 1

        values = await asyncio.wait_for(callback_future, 10)
        assert isinstance(values[0][0], datetime)
    finally:
        await client.stop()
        await server.stop()


# ---------------------------------------------------------------------------------------------
# Opt service
# ---------------------------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_opt_create_and_cancel():
    loop = asyncio.get_running_loop()
    opt_future = loop.create_future()
    cancel_future = loop.create_future()

    async def on_create_opt(payload):
        opt_future.set_result(payload)

    async def on_cancel_opt(payload):
        cancel_future.set_result(payload)

    server, url = make_server()
    server.add_handler('on_create_party_registration', on_create_party_registration)
    server.add_handler('on_create_opt', on_create_opt)
    server.add_handler('on_cancel_opt', on_cancel_opt)
    await server.run_async()

    client = OpenADRClient(ven_name='myven', vtn_url=url)
    try:
        await client.create_party_registration()
        message = client._create_message('oadrCreateOpt',
                                         opt_id='opt1', opt_type='optOut',
                                         opt_reason=enums.OPT_REASON.OVERRIDE_STATUS,
                                         ven_id=client.ven_id,
                                         created_date_time=datetime.now(timezone.utc),
                                         request_id='req1', event_id='event1', modification_number=0,
                                         targets=[{'resource_id': 'hvac1'}])
        response_type, response_payload = await client._perform_request('EiOpt', message)
        assert response_type == 'oadrCreatedOpt'
        assert response_payload['opt_id'] == 'opt1'
        assert response_payload['response']['response_code'] == 200

        payload = await asyncio.wait_for(opt_future, 5)
        assert payload['opt_type'] == 'optOut'
        assert payload['opt_reason'] == 'overrideStatus'
        assert payload['event_id'] == 'event1'
        assert payload['ven_id'] == 'ven123'
        assert server.opts['ven123'][0]['opt_id'] == 'opt1'

        message = client._create_message('oadrCancelOpt', opt_id='opt1', ven_id=client.ven_id, request_id='req2')
        response_type, response_payload = await client._perform_request('EiOpt', message)
        assert response_type == 'oadrCanceledOpt'
        assert response_payload['opt_id'] == 'opt1'
        payload = await asyncio.wait_for(cancel_future, 5)
        assert payload['opt_id'] == 'opt1'
        assert server.opts['ven123'] == []
    finally:
        await client.stop()
        await server.stop()


# ---------------------------------------------------------------------------------------------
# VTN-initiated report requests, cancellation and re-registration via oadrPoll
# ---------------------------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_request_and_cancel_report_via_poll():
    loop = asyncio.get_running_loop()
    update_future = loop.create_future()
    callback_future = loop.create_future()
    created_future = loop.create_future()
    canceled_future = loop.create_future()

    async def on_update_report(report):
        if not update_future.done():
            update_future.set_result(report)

    async def receive_values(values):
        if not callback_future.done():
            callback_future.set_result(values)

    async def on_created_report(payload):
        created_future.set_result(payload)

    async def on_canceled_report(payload):
        canceled_future.set_result(payload)

    async def on_register_report(report):
        return None     # Do not request anything at registration time

    server, url = make_server()
    server.add_handler('on_create_party_registration', on_create_party_registration)
    server.add_handler('on_register_report', on_register_report)
    server.add_handler('on_update_report', on_update_report)
    server.add_handler('on_created_report', on_created_report)
    server.add_handler('on_canceled_report', on_canceled_report)
    await server.run_async()

    client = OpenADRClient(ven_name='myven', vtn_url=url)
    add_ahri_status_report(client)
    try:
        await client.create_party_registration()
        await client.register_reports(client.reports)
        assert client.report_requests == []
        assert server.registered_reports['ven123'][0]['report_specifier_id'] == 'x-AHRI_STATUS'

        # The VTN now decides to request the report
        rrid = server.request_report('ven123', 'x-AHRI_STATUS', granularity=timedelta(seconds=2),
                                     callback=receive_values)
        assert server.pending_messages['ven123'][0][0] == 'oadrCreateReport'
        assert (rrid, 'Inst Power') in server.report_callbacks

        await client._poll()        # Receives oadrCreateReport, answers with oadrCreatedReport
        assert len(client.report_requests) == 1
        assert client.report_requests[0]['report_request_id'] == rrid
        assert client.report_requests[0]['r_ids'] == ['Inst Power', 'Operational State']
        created = await asyncio.wait_for(created_future, 5)
        assert created['pending_reports'][0]['report_request_id'] == rrid
        assert rrid in server.services['report_service'].created_reports['ven123']

        # Deliver one report
        await client.update_report(rrid)
        report = await client.pending_reports.get()
        message = client._create_message('oadrUpdateReport', ven_id=client.ven_id,
                                         request_id=utils.generate_id(), reports=[report])
        response_type, _ = await client._perform_request('EiReport', message)
        assert response_type == 'oadrUpdatedReport'
        update = await asyncio.wait_for(update_future, 5)
        assert update['report_request_id'] == rrid
        assert update['ven_id'] == 'ven123'
        values = await asyncio.wait_for(callback_future, 5)
        assert len(values) == 1

        # Cancel the report
        server.cancel_report('ven123', rrid)
        await client._poll()        # Receives oadrCancelReport, answers with oadrCanceledReport
        canceled = await asyncio.wait_for(canceled_future, 5)
        assert canceled['pending_reports'] == []
        assert client.report_requests == []
        assert server.requested_reports['ven123'] == []
        assert (rrid, 'Inst Power') not in server.report_callbacks
        assert rrid in server.services['report_service'].canceled_reports['ven123']

        # Nothing left to poll
        await client._poll()
    finally:
        await client.stop()
        await server.stop()


@pytest.mark.asyncio
async def test_request_reregistration_via_poll():
    registrations = []
    server, url = make_server()
    server.add_handler('on_create_party_registration', partial(on_create_party_registration, counter=registrations))
    await server.run_async()
    client = OpenADRClient(ven_name='myven', vtn_url=url)
    try:
        await client.create_party_registration()
        assert registrations == ['myven']
        server.request_reregistration('ven123')
        await client._poll()
        assert registrations == ['myven', 'myven']
        assert client.registration_id == 'reg123'
    finally:
        await client.stop()
        await server.stop()


# ---------------------------------------------------------------------------------------------
# Event responses carry the response code
# ---------------------------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_event_callback_receives_response_details():
    loop = asyncio.get_running_loop()
    callback_future = loop.create_future()

    async def event_callback(ven_id, event_id, opt_type, response_code, response_description, modification_number):
        callback_future.set_result(dict(ven_id=ven_id, event_id=event_id, opt_type=opt_type,
                                        response_code=response_code, response_description=response_description,
                                        modification_number=modification_number))

    async def on_event(event):
        return 'optOut'

    server, url = make_server()
    server.add_handler('on_create_party_registration', on_create_party_registration)
    await server.run_async()
    event_id = server.add_event(ven_id='ven123', signal_name='SIMPLE', signal_type='level',
                                intervals=[{'dtstart': datetime.now(timezone.utc) + timedelta(minutes=1),
                                            'duration': timedelta(minutes=10),
                                            'signal_payload': 1}],
                                callback=event_callback)
    client = OpenADRClient(ven_name='myven', vtn_url=url)
    client.add_handler('on_event', on_event)
    try:
        await client.create_party_registration()
        await client.sync_events()
        result = await asyncio.wait_for(callback_future, 5)
        assert result == {'ven_id': 'ven123', 'event_id': event_id, 'opt_type': 'optOut',
                          'response_code': 200, 'response_description': 'OK', 'modification_number': 0}
        # The callback stays registered so that a response to a cancellation is delivered too
        assert event_id in server.event_callbacks
        assert server.services['event_service'].event_opt_types[event_id] == 'optOut'
    finally:
        await client.stop()
        await server.stop()


# ---------------------------------------------------------------------------------------------
# Lenient schema validation and message hooks
# ---------------------------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_lenient_schema_mode_and_message_hooks():
    loop = asyncio.get_running_loop()
    update_future = loop.create_future()
    violations = []
    received = []
    sent = []

    async def on_update_report(report):
        if not update_future.done():
            update_future.set_result(report)

    async def schema_violation(raw, error, remote):
        violations.append(str(error))

    def message_received(message_type, ven_id, raw, payload, remote, schema_error):
        received.append((message_type, ven_id, schema_error is not None))

    async def message_sent(message_type, ven_id, raw, payload, in_reply_to, http_status):
        sent.append((message_type, ven_id, in_reply_to, http_status))

    hooks.register('schema_violation', schema_violation)
    hooks.register('message_received', message_received)
    hooks.register('message_sent', message_sent)

    server, url = make_server(validate_xml='lenient')
    server.add_handler('on_create_party_registration', on_create_party_registration)
    server.add_handler('on_update_report', on_update_report)
    await server.run_async()
    client = OpenADRClient(ven_name='myven', vtn_url=url)
    try:
        await client.create_party_registration()
        assert ('oadrCreatePartyRegistration', None, False) in received
        assert sent[-1][0] == 'oadrCreatedPartyRegistration'
        assert sent[-1][1] == 'ven123'
        assert sent[-1][2] == 'oadrCreatePartyRegistration'
        assert sent[-1][3] == 200

        # A schema-invalid report (text instead of a float) is accepted in lenient mode
        message = _update_report_message('<ei:payloadFloat><ei:value>Acme HVAC</ei:value></ei:payloadFloat>')
        response_type, _ = await client._perform_request('EiReport', message)
        assert response_type == 'oadrUpdatedReport'
        report = await asyncio.wait_for(update_future, 5)
        assert report['intervals'][0]['report_payload']['value'] == 'Acme HVAC'
        assert len(violations) == 1
        assert ('oadrUpdateReport', 'ven123', True) in received
    finally:
        await client.stop()
        await server.stop()
        hooks.clear()

    # In strict mode the same message is rejected and the violation hook still fires
    hooks.register('schema_violation', schema_violation)
    server, url = make_server(validate_xml='strict')
    server.add_handler('on_create_party_registration', on_create_party_registration)
    await server.run_async()
    client = OpenADRClient(ven_name='myven', vtn_url=url)
    try:
        await client.create_party_registration()
        message = _update_report_message('<ei:payloadFloat><ei:value>Acme HVAC</ei:value></ei:payloadFloat>')
        result = await client._perform_request('EiReport', message)
        assert result in (None, (None, {}))
        assert len(violations) == 2
    finally:
        await client.stop()
        await server.stop()
        hooks.clear()


def test_invalid_validate_xml_value():
    with pytest.raises(ValueError):
        OpenADRServer(vtn_id='x', validate_xml='sometimes')


# ---------------------------------------------------------------------------------------------
# VEN side: on_event may return (opt_type, response_code, description); text report values
# ---------------------------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_ven_event_handler_can_nak_with_response_code():
    loop = asyncio.get_running_loop()
    callback_future = loop.create_future()

    async def event_callback(ven_id, event_id, opt_type, response_code, response_description):
        callback_future.set_result((opt_type, response_code, response_description))

    async def on_event(event):
        return 'optOut', 460, 'Signal not supported'

    server, url = make_server()
    server.add_handler('on_create_party_registration', on_create_party_registration)
    await server.run_async()
    server.add_event(ven_id='ven123', signal_name='SIMPLE', signal_type='level',
                     intervals=[{'dtstart': datetime.now(timezone.utc) + timedelta(minutes=1),
                                 'duration': timedelta(minutes=10), 'signal_payload': 2}],
                     callback=event_callback)
    client = OpenADRClient(ven_name='myven', vtn_url=url)
    client.add_handler('on_event', on_event)
    try:
        await client.create_party_registration()
        await client.sync_events()
        assert await asyncio.wait_for(callback_future, 5) == ('optOut', 460, 'Signal not supported')
    finally:
        await client.stop()
        await server.stop()


def test_normalize_event_result():
    norm = OpenADRClient._normalize_event_result
    assert norm('optIn') == {'opt_type': 'optIn', 'response_code': 200, 'response_description': 'OK'}
    assert norm(('optOut', 460)) == {'opt_type': 'optOut', 'response_code': 460, 'response_description': 'OK'}
    assert norm({'opt_type': 'optOut', 'response_code': 461}) == \
        {'opt_type': 'optOut', 'response_code': 461, 'response_description': 'OK'}


@pytest.mark.asyncio
async def test_ven_text_report_value_is_sent_as_single_interval():
    client = OpenADRClient(ven_name='myven', vtn_url='http://localhost:1/OpenADR2/Simple/2.0b')
    client.ven_id = 'ven123'

    async def vendor_name():
        return 'Acme HVAC'

    client.add_report(callback=vendor_name, resource_id='hvac1', report_specifier_id='x-AHRI_STATIC',
                      report_name='x-AHRI_STATIC', r_id='Vendor_Name', measurement='Name of manufacturer',
                      unit='customUnit', report_duration=timedelta(hours=1))
    client.report_requests.append({'report_request_id': 'rr1', 'report_specifier_id': 'x-AHRI_STATIC',
                                   'report_back_duration': None, 'r_ids': ['Vendor_Name'],
                                   'granularity': timedelta(seconds=60), 'job': None})
    await client.update_report('rr1')
    report = await client.pending_reports.get()
    assert len(report.intervals) == 1
    assert report.intervals[0].report_payload.value == 'Acme HVAC'


@pytest.mark.asyncio
async def test_update_report_with_multiple_payloads_per_interval():
    """IntervalType allows several oadrReportPayload elements per interval; each must be delivered."""
    loop = asyncio.get_running_loop()
    update_future = loop.create_future()
    received = {}

    async def on_update_report(report):
        update_future.set_result(report)

    def make_callback(r_id):
        async def cb(values):
            received[r_id] = values
        return cb

    server, url = make_server()
    server.add_handler('on_create_party_registration', on_create_party_registration)
    server.add_handler('on_update_report', on_update_report)
    server.services['report_service'].report_callbacks[('rr1', 'Inst Power')] = make_callback('Inst Power')
    server.services['report_service'].report_callbacks[('rr1', 'Operational State')] = make_callback('Operational State')
    await server.run_async()
    client = OpenADRClient(ven_name='myven', vtn_url=url)
    try:
        await client.create_party_registration()
        second = ('<oadr:oadrReportPayload><ei:rID>Operational State</ei:rID><ei:payloadFloat><ei:value>2</ei:value>'
                  '</ei:payloadFloat></oadr:oadrReportPayload>')
        message = _update_report_message('<ei:payloadFloat><ei:value>4200.0</ei:value></ei:payloadFloat>')
        message = message.replace('</oadr:oadrReportPayload>', '</oadr:oadrReportPayload>' + second, 1)
        validate_xml_schema(message)
        response_type, _ = await client._perform_request('EiReport', message)
        assert response_type == 'oadrUpdatedReport'
        report = await asyncio.wait_for(update_future, 5)
        assert report['intervals'][0]['report_payload'][0]['value'] == 4200.0
        assert received['Inst Power'][0][1] == 4200.0
        assert received['Operational State'][0][1] == 2.0
    finally:
        await client.stop()
        await server.stop()


def test_error_response_types_and_measurement_namespaces():
    from openleadr.service import VTNService
    service = VTNService('vtn')
    assert service.error_response('oadrCreatePartyRegistration', 452, 'x')[0] == 'oadrResponse'
    assert service.error_response('oadrRequestEvent', 452, 'x')[0] == 'oadrDistributeEvent'
    assert service.error_response('oadrPoll', 452, 'x')[0] == 'oadrResponse'
    assert 'currencyPerKW' in enums._MEASUREMENT_NAMESPACES
