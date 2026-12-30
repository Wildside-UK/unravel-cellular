#!/usr/bin/ucode
// SPDX-License-Identifier: MPL-2.0
'use strict';

// Converts /etc/config/unravel into one JSON configuration per enabled
// instance. Values stay as UCI strings and lists; `unravel --uci-json` coerces
// scalar types, single-item lists and flattened script options against its own
// definitions and validates the result.

import { cursor } from 'uci';
import { stat, writefile } from 'fs';

const source = ARGV[0], stage = ARGV[1];
function fail(message) {
    warn('unravel: ' + message + '\n');
    exit(1);
}

const BOOLEANS = {
    '1': true, 'true': true, 'yes': true, 'y': true, 'on': true, 'enabled': true,
    '0': false, 'false': false, 'no': false, 'n': false, 'off': false, 'disabled': false,
};

// The options the converter reads itself, which never reach unravel.
function boolean(value, location) {
    if (value == null)
        return true;
    const parsed = type(value) == 'string' ? BOOLEANS[lc(trim(value))] : null;
    if (parsed == null)
        fail(location + ' must be a boolean');
    return parsed;
}

function options(section, exclude) {
    const result = {};
    for (let key in sort(keys(section)))
        if (substr(key, 0, 1) != '.' && !(key in exclude))
            result[key] = section[key];
    return result;
}

if (!source || !match(source, /^\/.*\/unravel$/) || !stage)
    fail('expected an absolute UCI path ending in /unravel and a staging directory');

const uci = cursor();
const sections = [];
// Loading the committed file by absolute path disables overlays and deltas.
if (!uci.load(source))
    fail('cannot load the committed UCI package: ' + uci.error());
uci.foreach('unravel', null, section => push(sections, section));

const instances = {};
for (let section in sections) {
    const name = section['.name'];
    if (section['.type'] != 'instance')
        continue;
    if (section['.anonymous'] || !match(name, /^[a-zA-Z0-9_]+$/))
        fail('instance sections require explicit names with letters, digits and underscores');
    instances[name] = { id: name, sections: {}, entries: [],
                        enabled: boolean(section.enabled, name + '.enabled'), syslog: true };
    instances[name].sections.network = options(section, { enabled: true, dry_run: true });
    if (section.dry_run != null)
        instances[name].dry_run = section.dry_run;
}

for (let section in sections) {
    const kind = section['.type'];
    const name = section['.name'];
    if (kind == 'instance')
        continue;
    if (!(kind in { law: true, reflectors: true, reflector: true, output: true, observability: true }))
        fail(name + ': unrecognized section type');
    if (type(section.instance) != 'string' || !(section.instance in instances))
        fail(name + ': option instance must identify a named instance');
    const instance = instances[section.instance];
    if (kind == 'reflector') {
        push(instance.entries, options(section, { instance: true }));
        continue;
    }
    if (kind in instance.sections)
        fail(instance.id + ': duplicate ' + kind + ' sections');
    switch (kind) {
    case 'law':
        const law = section.type;
        const own = options(section, { instance: true, type: true });
        instance.sections.law = own;
        if (law == null) {
            if (length(keys(own)))
                fail(name + ': a law with settings must specify its type');
            break;
        }
        if (type(law) != 'string' || law == 'name' || !match(law, /^[a-zA-Z0-9_]+$/))
            fail(name + ': invalid law selector');
        instance.law = law;
        break;
    case 'output':
        instance.syslog = boolean(section.use_syslog, name + '.use_syslog');
        instance.sections.output = options(section, { instance: true, use_syslog: true });
        break;
    default:
        instance.sections[kind] = options(section, { instance: true });
        if (kind == 'reflectors') {
            const reflectors = instance.sections.reflectors;
            if ('entries' in reflectors)
                fail(name + ': reflector entries must use reflector sections');
            // The legacy scalar sentinel disables pool files. List entries are paths.
            const files = type(reflectors.files) == 'string' ? trim(reflectors.files) : null;
            if (files == 'none' || files == '')
                reflectors.files = [];
        }
    }
}

for (let name, instance in instances) {
    if (!instance.enabled)
        continue;
    const config = {};
    if (instance.dry_run != null)
        config.dry_run = instance.dry_run;
    for (let kind, raw in instance.sections) {
        if (kind == 'law') {
            if (instance.law == null)
                continue;
            config.law = { name: instance.law };
            config.law[instance.law] = raw;
        } else {
            config[kind] = raw;
        }
    }
    if (length(instance.entries)) {
        config.reflectors ??= {};
        config.reflectors.entries = instance.entries;
    }

    const payload = sprintf('%J\n', config);
    const path = stage + '/' + name + '.json';
    // Check the actual length after writefile closes its buffered handle.
    if (writefile(path, payload) != length(payload) || stat(path)?.size != length(payload))
        fail(name + ': cannot write staged JSON');
    printf('%s %d\n', name, instance.syslog ? 1 : 0);
}
