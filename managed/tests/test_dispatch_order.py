import unittest
from managed.control import dispatch_order


def row(i,parent=None,state='queued',owners=None,kind='shortnote'):
    inputs={'automation_parent':parent} if parent else {}
    if owners is not None:inputs['owner_ids']=owners
    return {'id':i,'kind':kind,'state':state,'request':{'inputs':inputs}}


class DispatchOrderTests(unittest.TestCase):
    def test_pool_turns_preserve_each_legacy_subsequence(self):
        rows = [row('new'), row('child', 'parent'), row('linked'), row('r1', kind='reply'),
                row('r2', kind='reply'), row('contact', kind='firstcontact'),
                row('live', state='admitting')]
        def order(groups):
            pool = dict(prioritize_correspondence_notes=True, **groups)
            return dispatch_order(rows, {'sandbox_pool': pool}, {'linked'}, {'r2': 0})
        mail = dict(name='mail', kinds=['reply'], max_sandboxes=1)
        notes = dict(name='notes', kinds=['shortnote','firstcontact'], host='mail')
        legacy = [rows[i] for i in (6,4,3,2,5,1,0)]
        self.assertEqual(order({}), legacy)
        self.assertEqual(order(dict(groups=[dict(mail, kinds=mail['kinds']+notes['kinds'])])), legacy)
        self.assertEqual(order(dict(groups=[notes, mail])), [rows[i] for i in (6,4,5,3,1,2,0)])

    def test_continuations_first_then_arrival_order(self):
        rows=[row('a'),row('b'),row('rev-1','x'),row('c'),row('rev-2','y')]
        self.assertEqual([r['id'] for r in dispatch_order(rows)],['rev-1','rev-2','a','b','c'])

    def test_running_and_finished_work_before_queued(self):
        rows=[row('q1'),row('done',state='awaiting-review'),row('rev','x'),row('run',state='running')]
        self.assertEqual([r['id'] for r in dispatch_order(rows)],['done','run','rev','q1'])

    def test_recorded_correspondent_before_ownerless_backlog(self):
        rows=[row('a',owners=[]),row('b'),row('owned',owners=['contact-1']),row('rev','x'),row('c')]
        self.assertEqual([r['id'] for r in dispatch_order(rows)],['rev','owned','a','b','c'])

    def test_inherited_order_precedes_later_rows_within_existing_priority(self):
        rows=[{**row('later'), 'queue_order': 2},
              {**row('successor'), 'queue_order': 1},
              {**row('continuation', 'parent'), 'queue_order': 3}]
        self.assertEqual([r['id'] for r in dispatch_order(rows)],
                         ['continuation', 'successor', 'later'])

    def test_downstream_precedes_new_notes_and_revisions_without_pool(self):
        rows=[row('note'),row('revision','parent'),row('contact',kind='firstcontact'),
              row('mathesis',kind='mathesis'),row('finished',state='awaiting-review')]
        self.assertEqual([r['id'] for r in dispatch_order(rows)],
                         ['finished','contact','mathesis','revision','note'])

    def test_priority_lanes_and_followup_positions_are_preserved(self):
        rows=[row('revision','parent'),row('followup',owners=['scholar']),
              row('contact',kind='firstcontact'),row('mathesis',kind='mathesis'),
              row('correspondence'),row('reply',kind='reply')]
        config={'followup_lane':True,'sandbox_pool':{'prioritize_correspondence_notes':True}}
        # Saved priority applies inside each class, never across the chain.
        deferred={'revision':0,'mathesis':1,'contact':2}
        self.assertEqual([r['id'] for r in dispatch_order(rows,config,{'correspondence'},deferred)],
                         ['reply','correspondence','mathesis','contact','revision','followup'])
        # Interspersed followups retain exactly their pre-partition positions.
        from managed.control import downstream_order
        before=[rows[i] for i in (0,1,2,3)]
        self.assertEqual([r['id'] for r in downstream_order(before,config)],
                         ['contact','followup','mathesis','revision'])

    def test_downstream_class_keeps_parent_owner_and_arrival_priorities(self):
        rows=[{**row('late',kind='firstcontact'),'queue_order':9},
              row('owned',owners=['scholar'],kind='firstcontact'),
              row('mathesis','parent',kind='mathesis'),
              {**row('early',kind='firstcontact'),'queue_order':1},row('revision','parent')]
        self.assertEqual([r['id'] for r in dispatch_order(rows)],
                         ['mathesis','owned','early','late','revision'])


if __name__=='__main__':unittest.main()
