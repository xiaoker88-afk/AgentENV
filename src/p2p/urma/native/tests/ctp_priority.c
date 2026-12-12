/* Hardware-free regression tests compiled against the selected UMDK headers. */
#include <assert.h>
#include <errno.h>
#include <stdio.h>
#include <string.h>
#include <urma_api.h>
#include "../shim.h"

static urma_device_attr_t capabilities;
static urma_device_t device;
static urma_context_t context;
static urma_jfc_t jfc;
static urma_jfr_t jfr;
static urma_jetty_t jetty;
static int query_error, jfr_error, jetty_error;
static int jfr_created, jetty_created, jfr_deleted;
static uint8_t used_priority;

urma_status_t urma_query_device(urma_device_t *dev, urma_device_attr_t *attr)
{
    assert(dev == &device);
    if (query_error) {
        return (urma_status_t)-1;
    }
    *attr = capabilities;
    return URMA_SUCCESS;
}

urma_jfr_t *urma_create_jfr(urma_context_t *ctx, urma_jfr_cfg_t *cfg)
{
    assert(ctx == &context);
    assert(cfg->trans_mode == URMA_TM_RM);
    ++jfr_created;
    errno = jfr_error;
    return jfr_error ? NULL : &jfr;
}

urma_jetty_t *urma_create_jetty(urma_context_t *ctx, urma_jetty_cfg_t *cfg)
{
    assert(ctx == &context);
    assert(cfg->jfs_cfg.trans_mode == URMA_TM_RM);
    assert(cfg->shared.jfr == &jfr);
    used_priority = cfg->jfs_cfg.priority;
    ++jetty_created;
    errno = jetty_error;
    return jetty_error ? NULL : &jetty;
}

urma_status_t urma_delete_jfr(urma_jfr_t *value)
{
    assert(value == &jfr);
    ++jfr_deleted;
    return URMA_SUCCESS;
}

static void reset(void)
{
    memset(&capabilities, 0, sizeof(capabilities));
    context.dev = &device;
    query_error = jfr_error = jetty_error = 0;
    jfr_created = jetty_created = jfr_deleted = 0;
    used_priority = UINT8_MAX;
}

static void check(int expected_status, uint8_t expected_priority)
{
    urma_jetty_t *created_jetty = NULL;
    urma_jfr_t *created_jfr = NULL;
    uint8_t priority = 0;
    int status = aenv_urma_create_ctp_jetty(&context, &jfc, 64, 0xabcdef,
                                           &created_jetty, &created_jfr, &priority);
    assert(status == expected_status);
    assert(priority == expected_priority);
    if (status == 0) {
        assert(created_jetty == &jetty && created_jfr == &jfr);
        assert(used_priority == expected_priority);
    } else {
        assert(created_jetty == NULL && created_jfr == NULL);
    }
}

int main(void)
{
    reset();
    capabilities.dev_cap.priority_info[0].tp_type.bs.ctp = 1;
    check(0, 0);

    reset();
    capabilities.dev_cap.priority_info[0].tp_type.bs.rtp = 1;
    capabilities.dev_cap.priority_info[1].tp_type.bs.ctp = 1;
    capabilities.dev_cap.priority_info[1].SL = 4;
    check(0, 1); /* Use priority 1, not SL 4. */

    reset();
    capabilities.dev_cap.priority_info[4].tp_type.bs.rtp = 1;
    capabilities.dev_cap.priority_info[4].tp_type.bs.ctp = 1;
    capabilities.dev_cap.priority_info[4].tp_type.bs.utp = 1;
    capabilities.dev_cap.priority_info[9].tp_type.bs.ctp = 1;
    check(0, 4); /* Bitmask support, first matching entry. */

    reset();
    capabilities.dev_cap.priority_info[URMA_MAX_PRIORITY_CNT - 1].tp_type.bs.ctp = 1;
    check(0, URMA_MAX_PRIORITY_CNT - 1);

    reset();
    capabilities.dev_cap.priority_info[0].tp_type.bs.rtp = 1;
    check(-EOPNOTSUPP, UINT8_MAX);
    assert(jfr_created == 0 && jetty_created == 0);

    reset();
    query_error = 1;
    check(-EIO, UINT8_MAX);
    assert(jfr_created == 0 && jetty_created == 0);

    reset();
    capabilities.dev_cap.priority_info[1].tp_type.bs.ctp = 1;
    jfr_error = ENOMEM;
    check(-ENOMEM, 1);
    assert(jetty_created == 0);

    reset();
    capabilities.dev_cap.priority_info[1].tp_type.bs.ctp = 1;
    jetty_error = ENOSPC;
    check(-ENOSPC, 1);
    assert(jfr_deleted == 1);

    puts("CTP priority: 8 regression scenarios passed");
    return 0;
}
