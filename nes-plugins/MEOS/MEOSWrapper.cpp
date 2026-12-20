/*
    Licensed under the Apache License, Version 2.0 (the "License");
    you may not use this file except in compliance with the License.
    You may obtain a copy of the License at

        https://www.apache.org/licenses/LICENSE-2.0

    Unless required by applicable law or agreed to in writing, software
    distributed under the License is distributed on an "AS IS" BASIS,
    WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
    See the License for the specific language governing permissions and
    limitations under the License.
*/

#include <MEOSWrapper.hpp>

#include <cstdlib>
#include <ctime>
#include <filesystem>
#include <mutex>

namespace MEOS
{

static bool meos_initialized = false;
static std::mutex meos_init_mutex;

static void cleanupMeos()
{
    if (meos_initialized)
    {
        meos_finalize();
        meos_initialized = false;
    }
}

void Meos::ensureMeosInitialized()
{
    std::lock_guard<std::mutex> lk(meos_init_mutex);
    if (!meos_initialized)
    {
        /// Ensure a sane timezone environment before initializing MEOS (uses PostgreSQL tzdb)
        const char* tzEnv = std::getenv("TZ");
        if (!tzEnv || *tzEnv == '\0')
        {
            setenv("TZ", "UTC", 1);
        }
        /// PGTZ is used by the underlying PG timezone code; prefer same value as TZ
        const char* pgtzEnv = std::getenv("PGTZ");
        if (!pgtzEnv || *pgtzEnv == '\0')
        {
            const char* tzNow = std::getenv("TZ");
            setenv("PGTZ", tzNow ? tzNow : "UTC", 1);
        }
        /// Provide a tz database directory if none is set and a common system path exists
        const char* tzdirEnv = std::getenv("TZDIR");
        if (!tzdirEnv || *tzdirEnv == '\0')
        {
            namespace fs = std::filesystem;
            const char* candidates[] = {"/usr/share/zoneinfo", "/usr/lib/zoneinfo", "/usr/share/lib/zoneinfo"};
            for (const auto* cand : candidates)
            {
                std::error_code ec;
                if (fs::exists(cand, ec) && !ec)
                {
                    setenv("TZDIR", cand, 1);
                    break;
                }
            }
        }
        tzset();

        meos_initialize();
        /// An error returns the function's failure value with meos_errno set, rather than ending the
        /// process as the default handler does: a stream reading a malformed value refuses it and runs on.
        /// meos_initialize installs the default handler, so this comes after it.
        meos_initialize_noexit_error_handler();
        meos_initialized = true;
        /// Register cleanup function to be called at program exit
        std::atexit(cleanupMeos);
    }
}

}
