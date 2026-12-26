import {sortedIndexOf, sortedLastIndex} from 'lodash';

import {readFile, readdirSync, readFileSync, statSync} from 'fs';
import {tableFromIPC, Table} from 'apache-arrow/Arrow.node';

import {gunzipSync} from 'zlib';

import {MAX_ARROW_FILES, ARROW_PATH, UNCOMPRESSED_ARROW_FILES} from '../common/config';
import {ALL_LAYER_NAMES, Layer, shouldProduceOutput} from '../common/layers';
import {outputPath} from './sanitise';

type ArrowTableType = Table<any>;

import LRU from 'lru-cache';
const options = {max: MAX_ARROW_FILES, updateAgeOnGet: true, allowStale: true, ttl: 3 * 3600 * 1000},
    cache = new LRU<string, ArrowTableType>(options);

const dateFormat = new Intl.DateTimeFormat(['en-US'], {month: '2-digit', day: '2-digit', timeZone: 'UTC'});

export interface RowResult {
    h3lo: number;
    h3hi: number;
    minAgl: number;
    minAlt: number;
    minAltSig: number;
    maxSig: number;
    avgSig: number;
    avgCrc: number;
    count: number;
    avgGap: number;
    stations?: string;
    expectedGap?: number;
    numStations?: number;
}

type RowResultFunction = (data: RowResult | void) => void;

export function mergeRows(rows: RowResult[]): RowResult | void {
    if (!rows.length) return;
    if (rows.length === 1) return rows[0];

    let count = 0;
    let maxSig = -Infinity;
    let minAgl = Infinity;
    let minAlt = Infinity;
    let minAltSig = 0;
    let weightedSig = 0;
    let weightedGap = 0;
    let weightedCrc = 0;
    let expectedGap: number | undefined;

    for (const row of rows) {
        count += row.count;
        if (row.maxSig > maxSig) maxSig = row.maxSig;
        if (row.minAgl < minAgl) minAgl = row.minAgl;
        if (row.minAlt < minAlt) {
            minAlt = row.minAlt;
            minAltSig = row.minAltSig;
        }
        weightedSig += row.avgSig * row.count;
        weightedGap += row.avgGap * row.count;
        weightedCrc += row.avgCrc * row.count;
        if (row.expectedGap !== undefined) {
            expectedGap = expectedGap === undefined ? row.expectedGap : Math.min(expectedGap, row.expectedGap);
        }
    }

    return {
        h3lo: rows[0].h3lo,
        h3hi: rows[0].h3hi,
        count,
        maxSig,
        minAgl,
        minAlt,
        minAltSig,
        avgSig: count > 0 ? weightedSig / count : 0,
        avgGap: count > 0 ? weightedGap / count : 0,
        avgCrc: count > 0 ? weightedCrc / count : 0,
        expectedGap
    };
}

//
// Search a single file
export async function searchArrowFileInline(fileName: string, h3SplitLong: [number, number]): Promise<RowResult | void> {
    return new Promise<RowResult | void>((resolve) => {
        searchArrowFile(fileName, h3SplitLong, resolve);
    });
}

export function searchArrowFile(fileName: string, h3SplitLong: [number, number], resolve: RowResultFunction) {
    //
    let table = cache.get(fileName);

    // If the table is loaded then it's super quick to just search and return
    if (table) {
        searchTableForH3(fileName, table, h3SplitLong, resolve);
        return;
    }

    const filePath = outputPath(fileName);
    if (!filePath) {
        resolve();
        return;
    }

    // Otherwise we need to read it - cache the table itself
    // Read file, decompress if needed
    readFile(filePath, null, (err, arrowFileContents) => {
        if (err) {
            console.log(err);
            resolve();
            return;
        }

        try {
            const fileContents = fileName.match(/.gz$/) ? gunzipSync(arrowFileContents) : arrowFileContents;

            table = tableFromIPC([fileContents]);
            cache.set(fileName, table);
            searchTableForH3(fileName, table, h3SplitLong, resolve);
        } catch (e) {
            console.log('invalid arrow table', fileName, e);
            resolve();
        }
    });
}

// Encode a date string (YYYY, YYYY-MM, or YYYY-MM-DD) as a sortable integer
// Missing month/day default to 1 so "2026-03" encodes as 2026-03-01
function dateToNum(dateStr: string): number {
    const parts = dateStr.split('-');
    return (parseInt(parts[0]) || 0) * 384 + (parseInt(parts[1]) || 1) * 32 + (parseInt(parts[2]) || 1);
}

// Scan directory for files
export async function searchMatchingArrowFiles(station: string, dateStart: string, dateEnd: string, h3SplitLong: [number, number], oldest: Date | undefined, combine: (row: RowResult, date: string, layer: string) => void, layers?: string[]) {
    // Names are taken from the known layers, not from the request, so nothing
    // a caller supplies ends up in the regular expression below
    const requested = new Set(layers?.length ? layers : ['combined']);
    const effectiveLayers = [...ALL_LAYER_NAMES].filter((l) => requested.has(l));
    if (!effectiveLayers.length) return;

    const stationDir = outputPath(station);
    if (!stationDir) return;
    const includeCombined = effectiveLayers.includes('combined');
    const nonCombined = effectiveLayers.filter((l) => l !== 'combined');

    let layerPart: string;
    if (includeCombined && nonCombined.length > 0) layerPart = `(?:\\.(${nonCombined.join('|')}))?`;
    else if (!includeCombined) layerPart = `\\.(${nonCombined.join('|')})`;
    else layerPart = '';

    const fileMatcher = new RegExp(`(day|month|year)\\.([0-9-]+)${layerPart}\\.arrow\\.gz$`);

    const queryStart = dateStart ? dateToNum(dateStart) : 0;
    const queryEnd = dateEnd ? dateToNum(dateEnd) : Infinity;

    const pending = new Map<string, Promise<string>>();
    try {
        const files = readdirSync(stationDir)
            .map((fn) => {
                const m = fn.match(fileMatcher);
                if (!m) return null;
                return {periodType: m[1], date: m[2], layer: m[3] || 'combined', fileName: fn};
            })
            .filter((x): x is NonNullable<typeof x> => {
                if (!x) return false;
                const fileNum = dateToNum(x.date);
                if (fileNum < queryStart || fileNum > queryEnd) return false;
                // Daily layers use day.* files; non-daily layers use month/year files
                const isDaily = shouldProduceOutput(x.layer as Layer, 'day');
                return isDaily ? x.periodType === 'day' : x.periodType !== 'day';
            });

        for (const file of files) {
            if (file.periodType === 'day') {
                const fileDate = new Date(file.date);
                if (oldest && fileDate < oldest) continue;
            }

            const dateStr = file.periodType === 'day' ? dateFormat.format(new Date(file.date)).replace(' ', '-') : file.date;

            pending.set(
                file.fileName,
                new Promise<string>((resolve) => {
                    searchArrowFile(`${station}/${file.fileName}`, h3SplitLong, (row) => {
                        if (row) {
                            combine(row, dateStr, file.layer);
                        }
                        resolve(file.fileName);
                    });
                })
            );
            // Keep the queue size down so we don't run out of files
            // or memory
            if (pending.size > 0) {
                const done = await Promise.race(pending.values());
                pending.delete(done);
            }
        }
    } catch (e) {
        console.log(e);
    }
    await Promise.allSettled(pending.values());
}

function searchTableForH3(fileName: string, table: ArrowTableType, [h3lo, h3hi]: [number, number], resolve: RowResultFunction) {
    //
    try {
        const h3hiArray = table.getChild('h3hi')?.toArray();
        if (!h3hiArray) {
            console.log(`file ${fileName} is not in the correct format`);
            resolve();
            return;
        }

        // Find the first h3hi in the file
        const index = sortedIndexOf(h3hiArray, h3hi);

        // none found then it's not in the file
        if (index == -1) {
            resolve();
            return;
        }

        // We now know the range it could be in
        const lastIndex = sortedLastIndex(h3hiArray, h3hi);

        const h3loArray = table.getChild('h3lo')?.toArray();

        if (!h3loArray) {
            resolve();
            return;
        }

        // All the rows with h3hi
        const subset = h3loArray.subarray(index, lastIndex);

        // If one matches
        const subIndex = sortedIndexOf(subset, h3lo);
        if (subIndex == -1) {
            resolve();
            return;
        }

        resolve(table.get(subIndex + index)?.toJSON() as RowResult);
        return;
    } catch (e) {
        console.log('error searching arrow table', fileName, e);
    }
    resolve();
    return;
}

// Used to keep temporary copy - it's a global file so we can cache it like this
// easily enough
let arrowStationTable: Table<any> | null = null;
let arrowStationFileMTime: Date | null = null;

//
// This is an arrow version of stations.json we use it to speed up the
// name resolution from station ID when producing output
export function searchStationArrowFile(id: number): Record<string, any> | null {
    const fileName = ARROW_PATH + 'stations.arrow.gz';

    // Read file, decompress if needed
    try {
        // Check if file changed
        const fileStats = statSync(fileName);
        if (arrowStationFileMTime != fileStats.mtime) {
            arrowStationTable = null;
            arrowStationFileMTime = fileStats.mtime;
        }

        // Do we need to load it
        if (!arrowStationTable) {
            let arrowFileContents = readFileSync(fileName);

            const fileContents = fileName.match(/.gz$/) ? gunzipSync(arrowFileContents) : arrowFileContents;

            arrowStationTable = tableFromIPC<any>([fileContents]);
        }

        //
        const idArray = arrowStationTable.getChild('id')?.toArray();
        if (!idArray) {
            console.log(`file ${fileName} is not in the correct format`);
            return null;
        }

        // Find the sid in the file
        const index = sortedIndexOf(idArray, id);

        // none found then it's not in the file
        if (index == -1) {
            return null;
        }

        return arrowStationTable.get(index)?.toJSON() || null;
    } catch (e) {
        console.log(fileName, e);
    }
    return null;
}
