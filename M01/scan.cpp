#include <algorithm>
#include <array>
#include <bitset>
#include <charconv>
#include <chrono>
#include <cstdio>
#include <fstream>
#include <iostream>
#include <map>
#include <set>
#include <stdexcept>
#include <string>
#include <string_view>
#include <tuple>
#include <vector>
using namespace std;
using namespace chrono;
using Count = long long;

const int slots_per_day = 96;
using Slots = bitset<366 * slots_per_day>;

struct Month {
    int rows = 0;
    array<int, 3> nonempty{}, zeros{};
};

// Bitsets keep unique slots independent of the CSV's row order.
struct Sensor {
    Slots seen;
    Count rows = 0;
    array<Month, 12> months;
    array<Slots, 3> original;
    array<Slots, 2> valid_zeros;
};

// Applies to the 2022–2024 Madrid source. Both transition days have four
// unusable wall-clock labels (02:00 through 02:45).
int transition_slot(int y, month m, sys_days start) {
    auto day = sys_days(year(y) / m / Sunday[last]);
    return (day - start).count() * slots_per_day + 8;
}

void write_coverage(ostream& out, const map<int, Sensor>& sensors,
                    const array<int, 13>& limits, const Slots& excluded) {
    for (const auto& [id, sensor] : sensors) {
        for (int m = 0; m < 12; ++m) {
            const auto& raw = sensor.months[m];
            if (!raw.rows) continue;
            for (int j = 0; j < 3; ++j) {
                const auto& observations = sensor.original[j];
                int first = limits[m], last = limits[m+1]-1;
                while (first <= last && !observations.test(first)) ++first;
                while (last >= first && !observations.test(last)) --last;
                int valid = 0, zeros = 0, absent = 0, expected = 0;
                int length = 0, gaps = 0, longest = 0, longest_start = -1;
                int gap_start = -1;
                auto close_gap = [&] {
                    if (!length) return;
                    ++gaps;
                    if (length > longest) {
                        longest = length;
                        longest_start = gap_start;
                    }
                    length = 0;
                };
                for (int slot = first; slot <= last; ++slot) {
                    if (excluded.test(slot)) {
                        close_gap();
                        continue;
                    }
                    ++expected;
                    if (observations.test(slot)) {
                        ++valid;
                        zeros += j < 2 && sensor.valid_zeros[j].test(slot);
                        close_gap();
                    } else {
                        if (!length) gap_start = slot;
                        ++length;
                        absent += !sensor.seen.test(slot);
                    }
                }
                out << id << '\t' << m+1 << '\t' << j << '\t' << raw.rows
                    << '\t' << raw.nonempty[j] << '\t' << raw.zeros[j]
                    << '\t' << valid << '\t' << zeros
                    << '\t' << (valid ? first : -1) << '\t' << (valid ? last : -1)
                    << '\t' << expected << '\t' << absent << '\t' << gaps
                    << '\t' << longest << '\t' << longest_start << '\n';
            }
        }
    }
}

int main(int argc, char** argv) try {
    if (argc != 3 && argc != 4) return 2;
    bool coverage_enabled = argc == 4;
    int y = stoi(argv[2]);
    ifstream in(argv[1], ios::binary);
    string line;
    auto read = [&] {
        if (!getline(in,line)) return false;
        if (line.ends_with('\r')) line.pop_back();
        return true;
    };
    if (!read() || line!="sensor_id,entry_date,traffic_intensity,sensor_occupancy,avg_speed,read_error,is_interpolated")
        throw runtime_error("File or header error");
    auto start = sys_days(year(y)/January/1);
    array<int, 13> limits{};
    for (int m = 1; m <= 12; ++m)
        limits[m-1] = (sys_days(year(y)/month(m)/1) - start).count() * slots_per_day;
    limits[12] = (sys_days(year(y+1)/January/1) - start).count() * slots_per_day;
    int spring = transition_slot(y, March, start), autumn = transition_slot(y, October, start);
    Slots excluded;
    for (int i = 0; i < 4; ++i) excluded.set(spring+i).set(autumn+i);
    array<Count, 2> clock_rows{};
    vector<string> dates;
    for (auto d=start; d<sys_days(year(y+1)/January/1); d+=days(1)) {
        auto date = year_month_day(d);
        for(int q=0;q<96;++q) {
            char buf[64];
            snprintf(buf,sizeof buf,"%04d-%02u-%02u %02d:%02d:00",y,unsigned(date.month()),unsigned(date.day()),q/4,q%4*15);
            dates.emplace_back(buf);
        }
    }
    map<int,Sensor> sensors;
    map<string,Count> flags[2];
    array<Count,7> missing{};
    array<map<int,Count>,3> values;
    set<pair<int,int>> repeated;
    int first=dates.size(),last=-1,prev=-1;
    Sensor* sensor=nullptr;
    Count rows=0, incomplete=0, duplicates=0;
    auto number=[](string_view s) {
        int n;
        auto [p,e]=from_chars(s.data(),s.data()+s.size(),n);
        if(e!=errc{} || p!=s.data()+s.size()) throw runtime_error("Expected integer: "+string(s));
        return n;
    };
    auto parse=[&] {
        array<string_view,7> fields;
        string_view rest(line);
        bool any=false;
        for(int i=0;i<7;++i) {
            auto pos=rest.find(',');
            if((pos==rest.npos)!=(i==6)) throw runtime_error("Wrong field count");
            fields[i]=rest.substr(0,pos);
            if(fields[i].empty()) {++missing[i]; any=true;}
            if(i<6) rest.remove_prefix(pos+1);
        }
        incomplete+=any;
        int id=number(fields[0]);
        auto t=fields[1];
        if(t.size()!=19) throw runtime_error("Bad timestamp");
        auto two=[&](int p){return number(t.substr(p,2));};
        auto day=sys_days(year(y)/month(two(5))/std::chrono::day(two(8)));
        int slot=(day-start).count()*96+two(11)*4+two(14)/15;
        if(slot<0 || slot>=int(dates.size()) || dates[slot]!=t) throw runtime_error("Outside annual 15-minute grid");
        return tuple{id,slot,two(5)-1,fields};
    };
    while(read()) {
        ++rows;
        auto [id,slot,month_index,f]=parse();
        if(!sensor || prev!=id) {sensor=&sensors[id];prev=id;}
        ++sensor->rows;
        if(sensor->seen.test(slot)) {++duplicates; repeated.emplace(id,slot);}
        sensor->seen.set(slot);
        first=min(first,slot); last=max(last,slot);
        array<int, 3> measurements{};
        for(int j=0;j<3;++j) if(!f[j+2].empty()) {
            measurements[j] = number(f[j+2]);
            ++values[j][measurements[j]];
        }
        for(int j=0;j<2;++j) ++flags[j][string(f[j+5])];
        if (!coverage_enabled) continue;

        auto& raw = sensor->months[month_index];
        ++raw.rows;
        bool excluded_clock = excluded.test(slot);
        if (excluded_clock) ++clock_rows[slot >= autumn];
        auto interpolation = f[6];
        bool original = interpolation == "0";
        bool bits = interpolation.size() == 3 &&
                    interpolation.find_first_not_of("01") == string_view::npos;
        bool usable = !excluded_clock && f[5] == "N" && (original || bits);
        for (int j = 0; j < 3; ++j) {
            if (f[j+2].empty()) continue;
            ++raw.nonempty[j];
            int value = measurements[j];
            raw.zeros[j] += value == 0;
            if (!usable || (!original && interpolation[j] != '0') || value < 0) continue;
            if ((j == 1 && value > 100) || (j == 2 && value == 0)) continue;
            sensor->original[j].set(slot);
            if (j < 2 && value == 0) sensor->valid_zeros[j].set(slot);
        }
    }
    if(!in.eof() || !rows) throw runtime_error("Read error or empty file");
    cout<<"rows\t"<<rows<<"\nincomplete\t"<<incomplete<<"\nkey_duplicates\t"<<duplicates
        <<"\nfirst\t"<<dates[first]<<"\nlast\t"<<dates[last]<<'\n';
    for(int j=0;j<7;++j) cout<<"missing\t"<<j<<'\t'<<missing[j]<<'\n';
    for(int j=0;j<3;++j) for(auto [v,n]:values[j]) cout<<"value\t"<<j<<'\t'<<v<<'\t'<<n<<'\n';
    for(int j=0;j<2;++j) for(auto [v,n]:flags[j]) cout<<"flag\t"<<j<<'\t'<<v<<'\t'<<n<<'\n';
    for(auto& [id,s]:sensors) cout<<"sensor\t"<<id<<'\t'<<s.rows<<'\n';
    Count exact=0;
    if(!repeated.empty()) {
        set<string> unique;
        in.clear(); in.seekg(0); read();
        while(read()) {
            auto [id,slot,month_index,f]=parse();
            if(repeated.contains({id,slot}) && !unique.insert(line).second) ++exact;
        }
        if(!in.eof()) throw runtime_error("Second pass failed");
    }
    cout<<"exact_duplicates\t"<<exact<<'\n';
    if (coverage_enabled) {
        for (auto [id, slot] : repeated) {
            auto& sensor = sensors.at(id);
            for (auto& bits : sensor.original) bits.reset(slot);
            for (auto& bits : sensor.valid_zeros) bits.reset(slot);
        }
        ofstream out(argv[3], ios::binary);
        write_coverage(out, sensors, limits, excluded);
        out.close();
        if (!out) throw runtime_error("Coverage output failed");
        cout << "clock\tspring_nonexistent\t" << dates[spring] << '\t' << clock_rows[0] << '\n'
             << "clock\tautumn_ambiguous\t" << dates[autumn] << '\t' << clock_rows[1] << '\n';
    }
} catch(exception& e) {cerr<<e.what()<<'\n';return 1;}
