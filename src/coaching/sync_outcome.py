"""Qualify only explicit acquisition outcomes from the current sync invocation."""


def qualify(attempted):
    if not attempted:
        return dict(qualified=False, reason='no_provider_attempted')
    for provider, outcome, report in attempted:
        if outcome != 'ok':
            return dict(qualified=False, reason='provider_failed')
        if provider != 'strava' or not _strava_complete(report):
            return dict(qualified=False, reason='discovery_not_qualified')
    return dict(qualified=True, reason='observed_short_page')


def _strava_complete(report):
    if (not isinstance(report, dict) or report.get('provider') != 'strava'
            or 'provider_failure' not in report or report['provider_failure'] is not None
            or 'stop_reason' not in report or report['stop_reason'] is not None):
        return False
    coverage, invocation = report.get('coverage'), report.get('invocation')
    if not isinstance(coverage, dict) or not isinstance(invocation, dict):
        return False
    window = invocation.get('window_id')
    bounds = invocation.get('bounds')
    pages = invocation.get('pages_committed')
    if (coverage.get('state') != 'ended' or coverage.get('reason') != 'short_page'
            or 'next_page' not in coverage or coverage['next_page'] is not None
            or type(coverage.get('page_size')) is not int or coverage['page_size'] <= 0
            or type(window) is not int or window <= 0 or coverage.get('window_id') != window
            or type(pages) is not int or pages <= 0 or coverage.get('pages_committed') != pages
            or type(invocation.get('resumed')) is not bool or not isinstance(bounds, dict)
            or bounds != coverage.get('requested_bounds')
            or type(bounds.get('after')) is not int or type(bounds.get('before')) is not int
            or bounds['after'] >= bounds['before']):
        return False
    for phase in ('before_discovery', 'after_discovery'):
        results = invocation.get(phase)
        attempted = invocation.get(f'{phase}_attempted')
        if (not isinstance(results, dict) or type(attempted) is not int
                or any(kind != 'completed' or type(count) is not int or count < 1
                       for kind, count in results.items())
                or attempted != sum(results.values())):
            return False
    return True
